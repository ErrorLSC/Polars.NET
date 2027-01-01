namespace Kaminari.Samidare

open System
open System.Linq.Expressions
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Marshalling

[<AutoOpen>]
module internal ListTranslator =

    /// Which item of a list is meant.
    [<RequireQualifiedAccess>]
    type internal ListPlace =
        | First
        | Last
        | At of index: Expression

    /// Represents extracted components of list/array member access or method invocations
    type internal ListInvocation =
        | ListLen of target: Expression
        | ListContains of target: Expression * itemExpr: Expression
        | ListGet of target: Expression * indexExpr: Expression
        | ListFirst of target: Expression
        | ListLast of target: Expression
        /// `FirstOrDefault()`, `LastOrDefault()`, `ElementAtOrDefault(i)`: the item, or where the list has none there the value
        /// given (None: the default of the items' type).
        | ListItemOr of target: Expression * place: ListPlace * otherwise: Expression option
        | ListSum of target: Expression
        | ListMean of target: Expression
        | ListMin of target: Expression
        | ListMax of target: Expression
        | ListJoin of target: Expression * separatorExpr: Expression
        | ListHead of target: Expression * countExpr: Expression
        | ListTail of target: Expression * countExpr: Expression
        | ListSlice of target: Expression * offsetExpr: Expression * lengthExpr: Expression option
        | ListUnique of target: Expression
        | ListReverse of target: Expression
        | ListSort of target: Expression * descending: bool
        | ListSetIntersection of target: Expression * otherExpr: Expression
        | ListSetUnion of target: Expression * otherExpr: Expression
        | ListSetDifference of target: Expression * otherExpr: Expression
        | ListAny of target: Expression * predicateLambda: LambdaExpression option
        | ListAll of target: Expression * predicateLambda: LambdaExpression
        /// `Count(predicate)`, also `Where(predicate).Count()`.
        | ListCount of target: Expression * predicateLambda: LambdaExpression
        | ListSelect of target: Expression * mapperLambda: LambdaExpression
        /// `Where(predicate)`: the elements it holds for, in order.
        | ListWhere of target: Expression * predicateLambda: LambdaExpression
        /// `a.SequenceEqual(b)`: the same elements in the same order.
        | ListSequenceEqual of target: Expression * otherExpr: Expression
        /// `Single()`: the one item there is, null where there are none or several.
        | ListSingle of target: Expression
        /// `SingleOrDefault()`: as `ListItemOr`, null where there are several.
        | ListSingleOr of target: Expression * otherwise: Expression option
        /// `TakeWhile(p)`, or with `skipped` `SkipWhile(p)`: the elements before the first the predicate does not hold for, or those from it on.
        | ListWhile of target: Expression * predicateLambda: LambdaExpression * skipped: bool
        /// `MinBy(key)` and `MaxBy(key)`: the first of the items whose key is the least or the greatest.
        | ListExtremeBy of target: Expression * keyLambda: LambdaExpression * greatest: bool
        /// `Zip` of two lists or three, as long as the shortest: tuples of their items, or what a function makes of two.
        | ListZipped of targets: Expression list * selector: LambdaExpression option

    [<TailCall>]
    let rec internal unwrapSpanOrArray (expr: Expression) : Expression =
        match expr with
        | null -> null
        | :? UnaryExpression as u when
            u.NodeType = ExpressionType.Convert
            || u.NodeType = ExpressionType.ConvertChecked
            ->
            unwrapSpanOrArray u.Operand
        | :? MethodCallExpression as mc when
            mc.Method.Name = "op_Implicit"
            && mc.Arguments.Count = 1
            && (mc.Type.Name.StartsWith "ReadOnlySpan`1"
                || mc.Type.Name.StartsWith "Span`1"
                || mc.Type.Name.StartsWith "ReadOnlyMemory`1"
                || mc.Type.Name.StartsWith "Memory`1")
            ->
            unwrapSpanOrArray mc.Arguments.[0]
        | :? MethodCallExpression as mc when
            (mc.Method.Name = "AsSpan" || mc.Method.Name = "AsMemory")
            && not (isNull mc.Method.DeclaringType)
            && mc.Method.DeclaringType.Name = "MemoryExtensions"
            // (With a start it is some of the items.)
            && mc.Arguments.Count = 1
            ->
            unwrapSpanOrArray mc.Arguments.[0]
        | other -> other

    /// The elements of a `byte[]`, which is a binary column (one value), as a list of bytes; any other list as it is.
    let internal asElements (clrType: Type) (list: ScalarExpr) : ScalarExpr =
        if clrType = typeof<byte[]> then ScalarExpr.Cast(list, LogicalType.ListOf LogicalTypes.UInt8, true) else list

    /// A list written out in a query, as its element type and items: C#'s `new[] { a, b }` and `new List<T> { a, b }`, F#'s
    /// `[ a; b ]` (Cons cells ending in Empty) and `[| a; b |]`.
    let internal tryListItems (expr: Expression) : (Type * Expression list) option =
        let isFSharpList (t: Type) = not (isNull t) && t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<list<_>>
        let rec fsharpItems (e: Expression) (items: Expression list) =
            match e with
            | :? MethodCallExpression as mc when isNull mc.Object && isFSharpList mc.Method.DeclaringType ->
                match mc.Method.Name, List.ofSeq mc.Arguments with
                | "Cons", [ head; tail ] -> fsharpItems tail (head :: items)
                | "get_Empty", [] -> Some(List.rev items)
                | _ -> None
            | :? MemberExpression as me when isNull me.Expression && isFSharpList me.Type && me.Member.Name = "Empty" -> Some(List.rev items)
            // A tail already a value (`[]` evaluated before the query is read): its elements, as constants.
            | :? ConstantExpression as c when isFSharpList c.Type && not (isNull c.Value) ->
                let element = c.Type.GetGenericArguments().[0]
                let constants = [ for v in (c.Value :?> System.Collections.IEnumerable) -> Expression.Constant(v, element) :> Expression ]
                Some(List.rev items @ constants)
            | _ -> None
        let literal =
            match expr with
            | :? NewArrayExpression as nae when nae.NodeType = ExpressionType.NewArrayInit -> Some(nae.Type.GetElementType(), List.ofSeq nae.Expressions)
            | :? ListInitExpression as li when
                li.Type.IsGenericType
                && li.Type.GetGenericTypeDefinition() = typedefof<System.Collections.Generic.List<_>>
                && li.NewExpression.Arguments.Count = 0
                && li.Initializers |> Seq.forall (fun i -> i.AddMethod.Name = "Add" && i.Arguments.Count = 1)
                ->
                Some(li.Type.GetGenericArguments().[0], [ for i in li.Initializers -> i.Arguments.[0] ])
            | e when isFSharpList e.Type && not (e :? ConstantExpression) -> fsharpItems e [] |> Option.map (fun items -> e.Type.GetGenericArguments().[0], items)
            // An empty one, already a value (F#'s `[]` in a branch): the empty list of its type.
            | :? ConstantExpression as c when
                not (isNull c.Value)
                && (c.Type.IsArray || isFSharpList c.Type || c.Type.IsGenericType && c.Type.GetGenericTypeDefinition() = typedefof<System.Collections.Generic.List<_>>)
                && not ((c.Value :?> System.Collections.IEnumerable).GetEnumerator().MoveNext())
                ->
                Some((if c.Type.IsArray then c.Type.GetElementType() else c.Type.GetGenericArguments().[0]), [])
            | _ -> None
        literal

    /// A list written out of single values (not bytes: a `byte[]` is a binary value; not enums, whose layout is the column's),
    /// or of lists of such in turn (`new[] { x.A, x.B.Take(2).ToArray() }`): its element type and items.
    let internal tryListLiteral (expr: Expression) : (Type * Expression list) option =
        let rec isValue (element: Type) =
            let core = ClrTypeHelper.UnwrapCoreType element
            if element.IsArray then isValue (element.GetElementType())
            elif element.IsGenericType && (element.GetGenericTypeDefinition() = typedefof<list<_>> || element.GetGenericTypeDefinition() = typedefof<System.Collections.Generic.List<_>>) then
                isValue (element.GetGenericArguments().[0])
            else (element = typeof<string> || ClrTypeHelper.IsScalarType element) && not core.IsEnum && core <> typeof<byte>
        tryListItems expr |> Option.filter (fun (element, _) -> isValue element && (LogicalTypes.tryOfClrType element).IsSome)

    /// A list written out of objects (records, classes, anonymous objects, tuples), also of F# options of them (`[ Some
    /// { V = x.K }; None ]`, a None a null item): its element type and items.
    let internal tryObjectListLiteral (expr: Expression) : (Type * Expression list) option =
        let isObject (t: Type) =
            not (ClrTypeHelper.IsScalarType t)
            && t <> typeof<obj>
            && isNull (ClrTypeHelper.TryGetEnumerableElementType t)
            && not (t.IsGenericType && (t.GetGenericTypeDefinition() = typedefof<option<_>> || t.GetGenericTypeDefinition() = typedefof<voption<_>>))
        let isOptionOfObject (t: Type) = t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<option<_>> && isObject (t.GetGenericArguments().[0])
        tryListItems expr |> Option.filter (fun (element, _) -> isObject element || isOptionOfObject element)

    /// A dictionary is enumerable but keyed: `d[k]` and `d.Count` are not list operations.
    let internal isDictionary (t: Type) =
        typeof<System.Collections.IDictionary>.IsAssignableFrom t
        || (t :: List.ofArray (t.GetInterfaces()))
           |> List.exists (fun i ->
               i.IsGenericType
               && (i.GetGenericTypeDefinition() = typedefof<System.Collections.Generic.IDictionary<_, _>>
                   || i.GetGenericTypeDefinition() = typedefof<System.Collections.Generic.IReadOnlyDictionary<_, _>>))

    /// A predicate or selector: a lambda, or a static method group (`s.All(char.IsLetter)`) as the lambda that calls it; so is any other
    /// delegate (`tags.Count(isOurs)`) for a backend that calls it on the items itself.
    let internal (|AsLambda|_|) (e: Expression) : LambdaExpression option =
        match e with
        | :? LambdaExpression as lam -> Some lam
        | :? UnaryExpression as u when u.NodeType = ExpressionType.Quote -> Some(u.Operand :?> LambdaExpression)
        | _ when typeof<Delegate>.IsAssignableFrom e.Type ->
            match PartialEvaluator.tryEvaluate e with
            | Some(:? Delegate as d) when isNull d.Target && d.Method.IsStatic ->
                let parameters = e.Type.GetMethod("Invoke").GetParameters() |> Array.map (fun p -> Expression.Parameter(p.ParameterType, p.Name))
                if parameters.Length = d.Method.GetParameters().Length then
                    Some(Expression.Lambda(e.Type, Expression.Call(d.Method, parameters |> Array.map (fun p -> p :> Expression)), parameters))
                else
                    None
            | Some(:? Delegate) when CompilationScope.TryCurrent |> Option.exists (fun scope -> not scope.Backend.CallsBack) ->
                let parameters = e.Type.GetMethod("Invoke").GetParameters() |> Array.map (fun p -> Expression.Parameter(p.ParameterType, p.Name))
                Some(Expression.Lambda(e.Type, Expression.Invoke(e, parameters |> Array.map (fun p -> p :> Expression)), parameters))
            | _ -> None
        | _ -> None

    /// The function of a Select or a Where: a lambda, and for a backend that calls it on the items itself a delegate too.
    let internal (|OfItems|_|) (e: Expression) : LambdaExpression option =
        match e with
        | :? LambdaExpression as lam -> Some lam
        | AsLambda lam when CompilationScope.TryCurrent |> Option.exists (fun scope -> not scope.Backend.CallsBack) -> Some lam
        | _ -> None

    let internal isListContainer (t: Type) =
        t <> typeof<string>
        && not (typeof<System.Text.RegularExpressions.MatchCollection>.IsAssignableFrom t)
        && not (isDictionary t)
        && (t.IsArray || typeof<System.Collections.IEnumerable>.IsAssignableFrom t)

    /// A list function over a list written out of objects, whose lambda reads members of its element only
    /// (`new[] { new P(x.A, x.S), new P(x.B, "k") }.Max(e => e.V)`), as the function over the values the lambda gives for
    /// each (`new[] { x.A, x.B }.Max()`): the objects are never made. Each object built in place of members it keeps (an
    /// anonymous object, a tuple, a record whose constructor keeps its arguments, an object of its setters), or one of
    /// constants evaluated before.
    let internal tryUnfoldObjectList (expr: Expression) : Expression option =
        match expr with
        | :? MethodCallExpression as call when
            isNull call.Object && call.Method.DeclaringType = typeof<System.Linq.Enumerable> && call.Arguments.Count = 2
            ->
            match tryObjectListLiteral (ExpressionPatterns.unwrap call.Arguments.[0]), ExpressionPatterns.unwrap call.Arguments.[1] with
            | Some(element, (_ :: _ as items)), (:? LambdaExpression as lam) when lam.Parameters.Count = 1 ->
                let membersOf (item: Expression) =
                    let keeps =
                        match ExpressionPatterns.unwrap item with
                        | :? NewExpression as made ->
                            ScopeNavigation.isTupleOrAnonType made.Type
                            || not (isNull made.Constructor) && ConstructorMembers.keepsArguments made.Constructor = Some true
                        | :? MemberInitExpression as init -> init.NewExpression.Arguments.Count = 0
                        | :? MethodCallExpression as made -> RowExpressions.buildsTuple made
                        // An object of constants, already evaluated: its members' values.
                        | :? ConstantExpression as c -> not (isNull c.Value)
                        | _ -> false
                    match ExpressionPatterns.unwrap item with
                    // A tuple of constants: its items (fields, which the bindings of an object's properties leave out).
                    | :? ConstantExpression as c when (c.Value :? System.Runtime.CompilerServices.ITuple) && c.Type.IsGenericType ->
                        let tuple = c.Value :?> System.Runtime.CompilerServices.ITuple
                        let types = c.Type.GetGenericArguments()
                        if tuple.Length > 7 then None
                        else Some(Map.ofList [ for i in 0 .. tuple.Length - 1 -> $"Item{i + 1}", Expression.Constant(tuple.[i], types.[i]) :> Expression ])
                    | unwrapped when keeps -> RowExpressions.tryExtractMemberBindings unwrapped |> Option.map Map.ofList
                    | _ -> None
                let parameter = lam.Parameters.[0]
                // The lambda's body for one object: each member it reads, that object's argument; None where it reads the
                // element otherwise, or a member the object was not given.
                let bodyFor (members: Map<string, Expression>) =
                    let mutable whole = false
                    let visitor =
                        { new ExpressionVisitor() with
                            override _.VisitMember(node: MemberExpression) =
                                if obj.ReferenceEquals(node.Expression, parameter) then
                                    match members.TryFind node.Member.Name with
                                    | Some value when value.Type = node.Type -> value
                                    | Some value -> Expression.Convert(value, node.Type) :> Expression
                                    | None -> whole <- true; node :> Expression
                                else base.VisitMember node
                            override _.VisitParameter(node: ParameterExpression) =
                                if obj.ReferenceEquals(node, parameter) then whole <- true
                                node :> Expression }
                    let body = visitor.Visit lam.Body
                    if whole then None else Some body
                let bodies = items |> List.map (membersOf >> Option.bind bodyFor)
                if element = parameter.Type && bodies |> List.forall Option.isSome then
                    let values = Expression.NewArrayInit(lam.ReturnType, bodies |> List.map Option.get) :> Expression
                    let sequence = typedefof<System.Collections.Generic.IEnumerable<_>>.MakeGenericType lam.ReturnType
                    let enumerable (name: string) (arguments: Expression list) =
                        typeof<System.Linq.Enumerable>.GetMethods()
                        |> Seq.filter (fun m -> m.Name = name && m.GetParameters().Length = arguments.Length)
                        |> Seq.choose (fun m ->
                            let m = if m.IsGenericMethodDefinition then (if m.GetGenericArguments().Length = 1 then (try Some(m.MakeGenericMethod lam.ReturnType) with _ -> None) else None) else Some m
                            m |> Option.filter (fun m ->
                                let ps = m.GetParameters()
                                ps.[0].ParameterType = sequence
                                && Seq.forall2 (fun (p: Reflection.ParameterInfo) (a: Expression) -> p.ParameterType.IsAssignableFrom a.Type) ps.[1..] arguments.Tail))
                        |> Seq.tryHead
                        |> Option.map (fun m -> Expression.Call(m, arguments) :> Expression)
                    let itself = let v = Expression.Parameter(lam.ReturnType, "v") in Expression.Lambda(v, v) :> Expression
                    match call.Method.Name with
                    | "Select" -> Some values
                    | "Sum" | "Average" | "Min" | "Max" -> enumerable call.Method.Name [ values ]
                    | "Count" | "Any" | "All" when lam.ReturnType = typeof<bool> -> enumerable call.Method.Name [ values; itself ]
                    | _ -> None
                else
                    None
            | _ -> None
        | _ -> None

    /// One element taken out of a list: `l[i]`, `l.First()`, `l.Last()`, `l.ElementAt(i)` (and their OrDefault forms).
    let internal isTakenFromList (e: Expression) =
        let isPredicate (argument: Expression) = typeof<Delegate>.IsAssignableFrom argument.Type
        match e with
        | :? BinaryExpression as b when b.NodeType = ExpressionType.ArrayIndex -> isListContainer b.Left.Type
        | :? MethodCallExpression as call ->
            match call.Method.Name, (if isNull call.Object then Seq.tryHead call.Arguments else Some call.Object) with
            | "get_Item", Some source -> not (isNull call.Object) && call.Arguments.Count = 1 && isListContainer source.Type
            | ("First" | "Last" | "FirstOrDefault" | "LastOrDefault"), Some source ->
                call.Method.DeclaringType = typeof<System.Linq.Enumerable> && isListContainer source.Type
                && (call.Arguments.Count = 1 || call.Arguments.Count = 2 && isPredicate call.Arguments.[1] && managedEngine ())
            | ("Single" | "SingleOrDefault" | "MinBy" | "MaxBy"), Some source ->
                call.Method.DeclaringType = typeof<System.Linq.Enumerable> && isListContainer source.Type
                && (call.Arguments.Count = 1 || call.Arguments.Count = 2 && isPredicate call.Arguments.[1]) && managedEngine ()
            | ("ElementAt" | "ElementAtOrDefault"), Some source ->
                call.Method.DeclaringType = typeof<System.Linq.Enumerable> && call.Arguments.Count = 2 && call.Arguments.[1].Type = typeof<int> && isListContainer source.Type
            | _ -> false
        | _ -> false

    /// A MemoryExtensions call over an array or list as a span (C# 14 binds `array.Max()`, `array.Contains(x)` so) as the
    /// Enumerable method of its name over the array: the same result for the methods both have.
    let internal tryAsEnumerableCall (expr: Expression) : Expression option =
        match expr with
        | :? MethodCallExpression as mc when
            isNull mc.Object
            && mc.Arguments.Count >= 1
            && not (isNull mc.Method.DeclaringType)
            && mc.Method.DeclaringType.Name = "MemoryExtensions"
            ->
            let source = unwrapSpanOrArray mc.Arguments.[0]
            let element = if isNull source then null else ClrTypeHelper.TryGetEnumerableElementType source.Type
            if obj.ReferenceEquals(source, mc.Arguments.[0]) || isNull element || not (isListContainer source.Type) then
                None
            else
                let rest = mc.Arguments |> Seq.skip 1 |> List.ofSeq
                let sequenceType = typedefof<System.Collections.Generic.IEnumerable<_>>.MakeGenericType element
                let fits (m: Reflection.MethodInfo) =
                    let ps = m.GetParameters()
                    ps.Length = rest.Length + 1
                    && ps.[0].ParameterType = sequenceType
                    && Seq.forall2 (fun (p: Reflection.ParameterInfo) (a: Expression) -> p.ParameterType.IsAssignableFrom a.Type) ps.[1..] rest
                typeof<System.Linq.Enumerable>.GetMethods()
                |> Seq.filter (fun m -> m.Name = mc.Method.Name)
                |> Seq.choose (fun m ->
                    if not m.IsGenericMethodDefinition then Some m
                    elif m.GetGenericArguments().Length = 1 then (try Some(m.MakeGenericMethod element) with _ -> None)
                    else None)
                |> Seq.tryFind fits
                |> Option.map (fun m -> Expression.Call(m, (if sequenceType.IsAssignableFrom source.Type then source else Expression.Convert(source, sequenceType) :> Expression) :: rest) :> Expression)
        | _ -> None

    /// Pattern matching indexed string split: target.Split(sep)[idx]
    let internal (|SplitIndexAccess|_|) (expr: Expression) : (Expression * string * int) option =
        match expr with
        | ArrayIndexOp(target, indexExpr) ->
            match unwrapSpanOrArray target with
            | MethodCall(m, strTarget, sepExpr :: _) when
                m.DeclaringType = typeof<string>
                && m.Name = "Split"
                && not (isNull strTarget)
                && strTarget.Type = typeof<string>
                ->
                let sepOpt =
                    match PartialEvaluator.tryEvaluate sepExpr with
                    | Some(:? char as c) -> Some(string c)
                    | Some(:? string as s) -> Some s
                    | Some(:? (char array) as ca) when ca.Length = 1 -> Some(string ca.[0])
                    | Some(:? (string array) as sa) when sa.Length = 1 -> Some sa.[0]
                    | _ -> None

                let idxOpt =
                    match PartialEvaluator.tryEvaluate indexExpr with
                    | Some(:? int as i) when i >= 0 -> Some i
                    | _ -> None

                match sepOpt, idxOpt with
                | Some sep, Some idx -> Some(strTarget, sep, idx)
                | _ -> None
            | _ -> None
        | _ -> None

    let internal (|ListInvocation|_|) (expr: Expression) : ListInvocation option =
        match expr with
        // 1. Array / Indexer / Property Access
        | :? UnaryExpression as u when u.NodeType = ExpressionType.ArrayLength -> Some(ListLen u.Operand)
        | ArrayIndexOp(target, indexExpr) -> Some(ListGet(target, indexExpr))

        | MemberAccess(target, m) when
            not (isNull target)
            && (target.Type.IsArray && m.Name = "Length"
                || isListContainer target.Type && m.Name = "Count")
            ->
            Some(ListLen target)

        // 2. Instance Methods (Contains, Indexer get_Item)
        | MethodCall(m, target, [ arg ]) when not (isNull target) && isListContainer target.Type ->
            match m.Name with
            | "Contains" -> Some(ListContains(target, arg))
            | "get_Item" -> Some(ListGet(target, arg))
            | _ -> None

        // 3. Special Static Methods (MemoryExtensions.Contains, string.Join)
        | MethodCall(m, null, [ spanExpr; itemExpr ]) when
            not (isNull m.DeclaringType)
            && m.DeclaringType.Name = "MemoryExtensions"
            && m.Name = "Contains"
            ->
            let target = unwrapSpanOrArray spanExpr
            if isListContainer target.Type then Some(ListContains(target, itemExpr)) else None

        // C# 14 binds array.Contains(x) to MemoryExtensions.Contains(span, x, comparer: null).
        | MethodCall(m, null, [ spanExpr; itemExpr; comparerExpr ]) when
            not (isNull m.DeclaringType)
            && m.DeclaringType.Name = "MemoryExtensions"
            && m.Name = "Contains"
            && isNullConstantExpr comparerExpr
            ->
            let target = unwrapSpanOrArray spanExpr
            if isListContainer target.Type then Some(ListContains(target, itemExpr)) else None

        // A list column joined; items written inline (`string.Join(sep, new object[] { a, b })`) join as values.
        | MethodCall(m, null, [ sepExpr; target ]) when
            m.DeclaringType = typeof<string>
            && m.Name = "Join"
            && isListContainer target.Type
            && target.NodeType <> ExpressionType.NewArrayInit
            ->
            Some(ListJoin(target, sepExpr))

        // The characters of a text (`s.Count(char.IsDigit)`, `s.All(c => c != ' ')`, `s.Distinct().Count()`).
        | MethodCall(m, null, target :: args) when m.DeclaringType = typeof<System.Linq.Enumerable> && target.Type = typeof<string> ->
            match m.Name, args with
            | "Any", [ AsLambda lam ] -> Some(ListAny(target, Some lam))
            | "All", [ AsLambda lam ] -> Some(ListAll(target, lam))
            | "Count", [ AsLambda lam ] -> Some(ListCount(target, lam))
            | "Distinct", [] -> Some(ListUnique target)
            | _ -> None

        // `Where(p).Count()` and `Where(p).Any()` are `Count(p)` and `Any(p)`.
        | MethodCall(m, null, [ MethodCall(where, null, [ source; AsLambda lam ]) ]) when
            m.DeclaringType = typeof<System.Linq.Enumerable>
            && where.DeclaringType = typeof<System.Linq.Enumerable>
            && where.Name = "Where"
            && lam.Parameters.Count = 1
            && (source.Type = typeof<string> || isListContainer source.Type)
            && (m.Name = "Count" || m.Name = "Any")
            ->
            Some(if m.Name = "Count" then ListCount(source, lam) else ListAny(source, Some lam))

        // `a.SequenceEqual(b)` of arrays, which C# 14 binds to the span method (MemoryExtensions) where it can.
        | MethodCall(m, null, [ a; b ]) when
            m.Name = "SequenceEqual" && not (isNull m.DeclaringType) && m.DeclaringType.Name = "MemoryExtensions"
            && isListContainer (unwrapSpanOrArray a).Type
            ->
            Some(ListSequenceEqual(unwrapSpanOrArray a, unwrapSpanOrArray b))

        // 4. Enumerable / Queryable Static Extension Methods (1 & 2 args)
        | MethodCall(m, null, target :: args) when
            (m.DeclaringType = typeof<System.Linq.Enumerable> || m.DeclaringType = typeof<System.Linq.Queryable> && m.Name = "Contains")
            && isListContainer target.Type
            ->
            match m.Name, args with
            // The first, the last, the one the predicate holds for: that of those it holds for.
            | ("First" | "Last" | "Single"), [ AsLambda lam ] when lam.Parameters.Count = 1 ->
                let kept = Expression.Call(typeof<System.Linq.Enumerable>, "Where", [| m.ReturnType |], target, lam)
                Some(match m.Name with "First" -> ListFirst kept | "Last" -> ListLast kept | _ -> ListSingle kept)
            | "Single", [] -> Some(ListSingle target)
            | "SingleOrDefault", [] -> Some(ListSingleOr(target, None))
            | "SingleOrDefault", first :: rest when rest.Length < 2 ->
                match first, rest with
                | AsLambda lam, _ when lam.Parameters.Count = 1 && lam.ReturnType = typeof<bool> && m.GetParameters().[1].ParameterType <> m.ReturnType ->
                    Some(ListSingleOr(Expression.Call(typeof<System.Linq.Enumerable>, "Where", [| m.ReturnType |], target, lam), List.tryHead rest))
                | otherwise, [] -> Some(ListSingleOr(target, Some otherwise))
                | _ -> None
            | ("TakeWhile" | "SkipWhile"), [ AsLambda lam ] when managedEngine () -> Some(ListWhile(target, lam, (m.Name = "SkipWhile")))
            | ("MinBy" | "MaxBy"), [ AsLambda lam ] when managedEngine () -> Some(ListExtremeBy(target, lam, (m.Name = "MaxBy")))
            | "Zip", [ second; AsLambda lam ] when managedEngine () -> Some(ListZipped([ target; second ], Some lam))
            | "Zip", ([ _ ] | [ _; _ ]) when managedEngine () -> Some(ListZipped(target :: args, None))
            // With the element's index.
            | "Select", [ AsLambda lam ] when lam.Parameters.Count = 2 && managedEngine () -> Some(ListSelect(target, lam))
            | "Where", [ AsLambda lam ] when lam.Parameters.Count = 2 && managedEngine () -> Some(ListWhere(target, lam))

            // 1-arg operations
            | ("Count" | "LongCount"), [] -> Some(ListLen target)
            | "First", [] -> Some(ListFirst target)
            | "Last", [] -> Some(ListLast target)
            | "FirstOrDefault", [] -> Some(ListItemOr(target, ListPlace.First, None))
            | "LastOrDefault", [] -> Some(ListItemOr(target, ListPlace.Last, None))
            | "Sum", [] -> Some(ListSum target)
            | "Average", [] -> Some(ListMean target)
            | "Min", [] -> Some(ListMin target)
            | "Max", [] -> Some(ListMax target)
            | "Distinct", [] -> Some(ListUnique target)
            | "Reverse", [] -> Some(ListReverse target)
            | "Order", [] -> Some(ListSort(target, false))
            | "OrderDescending", [] -> Some(ListSort(target, true))
            | "Any", [] -> Some(ListAny(target, None))

            // 2-arg value/collection operations
            | "Contains", [ itemExpr ] -> Some(ListContains(target, itemExpr))
            | "ElementAt", [ indexExpr ] -> Some(ListGet(target, indexExpr))
            | "ElementAtOrDefault", [ indexExpr ] when indexExpr.Type = typeof<int> -> Some(ListItemOr(target, ListPlace.At indexExpr, None))
            // The first (or last) the predicate holds for, or the value given where there is none.
            | ("FirstOrDefault" | "LastOrDefault"), first :: rest when rest.Length < 2 ->
                let place = if m.Name = "FirstOrDefault" then ListPlace.First else ListPlace.Last
                match first, rest with
                | AsLambda lam, _ when lam.Parameters.Count = 1 && lam.ReturnType = typeof<bool> && m.GetParameters().[1].ParameterType <> m.ReturnType ->
                    let kept = Expression.Call(typeof<System.Linq.Enumerable>, "Where", [| m.ReturnType |], target, lam)
                    Some(ListItemOr(kept, place, List.tryHead rest))
                | otherwise, [] -> Some(ListItemOr(target, place, Some otherwise))
                | _ -> None
            | "Take", [ RangeValue range ] ->
                RangeValue.tryFromStart range
                |> Option.map (fun (first, count) ->
                    ListSlice(target, Expression.Constant first, count |> Option.map (fun c -> Expression.Constant c :> Expression)))
            | "Take", [ countExpr ] when countExpr.Type = typeof<int> -> Some(ListHead(target, countExpr))
            | "TakeLast", [ countExpr ] -> Some(ListTail(target, countExpr))
            | "Skip", [ countExpr ] -> Some(ListSlice(target, countExpr, None))
            | "Intersect", [ otherExpr ] -> Some(ListSetIntersection(target, otherExpr))
            | "SequenceEqual", [ otherExpr ] -> Some(ListSequenceEqual(target, otherExpr))
            | "Union", [ otherExpr ] -> Some(ListSetUnion(target, otherExpr))
            | "Except", [ otherExpr ] -> Some(ListSetDifference(target, otherExpr))

            // 2-arg lambda operations
            | ("OrderBy" | "OrderByDescending"), [ Lambda([ p ], body) ] when body = (p :> Expression) ->
                Some(ListSort(target, m.Name = "OrderByDescending"))
            | "Any", [ AsLambda lam ] -> Some(ListAny(target, Some lam))
            | "All", [ AsLambda lam ] -> Some(ListAll(target, lam))
            | ("Count" | "LongCount"), [ AsLambda lam ] when lam.Parameters.Count = 1 -> Some(ListCount(target, lam))
            | "Select", [ OfItems lam ] when lam.Parameters.Count = 1 -> Some(ListSelect(target, lam))
            | "Where", [ OfItems lam ] when lam.Parameters.Count = 1 -> Some(ListWhere(target, lam))
            // An aggregate of what a selector gives: the aggregate of the list it selects (Enumerable's own definition).
            | ("Sum" | "Average" | "Min" | "Max"), [ AsLambda lam ] when lam.Parameters.Count = 1 ->
                let selected =
                    Expression.Call(typeof<System.Linq.Enumerable>, "Select", [| lam.Parameters.[0].Type; lam.ReturnType |], target, lam) :> Expression
                match m.Name with
                | "Sum" -> Some(ListSum selected)
                | "Average" -> Some(ListMean selected)
                | "Min" -> Some(ListMin selected)
                | _ -> Some(ListMax selected)
            | _ -> None

        | _ -> None

    /// `TensorPrimitives.Distance(x.V, q)`, `CosineSimilarity` and `Dot` of floats or doubles: the metric and the two vectors.
    let internal (|VectorInvocation|_|) (expr: Expression) : (VectorMetric * Expression * Expression) option =
        match expr with
        | MethodCall(m, null, [ first; second ]) when
            not (isNull m.DeclaringType)
            && m.DeclaringType.FullName = "System.Numerics.Tensors.TensorPrimitives"
            && (expr.Type = typeof<float32> || expr.Type = typeof<double>)
            ->
            match m.Name with
            | "Distance" -> Some(VectorMetric.Euclidean, first, second)
            | "CosineSimilarity" -> Some(VectorMetric.CosineSimilarity, first, second)
            | "Dot" -> Some(VectorMetric.InnerProduct, first, second)
            | _ -> None
        | _ -> None

    /// Two vectors measured. One the query has captured (an array, a list) is written out of its numbers.
    let internal translateVectorInvocation (eval: ScalarExprEvaluator) (ctx: TranslationContext) (item: Type) (metric: VectorMetric, first: Expression, second: Expression) : ScalarExpr option =
        let itemType = if item = typeof<float32> then LogicalTypes.Float32 else LogicalTypes.Float64
        let written (numbers: LiteralValue list) =
            match numbers with
            | [] -> ScalarExpr.Literal(LiteralValue.EmptyList itemType)
            | _ -> ScalarExpr.Function(ScalarFunction.ListOf, numbers |> List.map ScalarExpr.Literal, LogicalType.ListOf itemType)
        let vector (e: Expression) =
            let list = unwrapSpanOrArray e
            if not (isListContainer list.Type) then None
            else
                match PartialEvaluator.tryEvaluate list with
                | Some(:? seq<float32> as numbers) -> Some(written [ for n in numbers -> LiteralValue.Float32 n ])
                | Some(:? seq<double> as numbers) -> Some(written [ for n in numbers -> LiteralValue.Float64 n ])
                | _ -> eval ctx list
        match vector first, vector second with
        | Some a, Some b -> Some(ScalarExprOps.vectorDistance metric itemType ScalarExprOps.unguarded a b)
        | _ -> None

    /// Whether .NET's method is called on the rows where the function of lists it is written as does not take what it is given (a predicate with no expression
    /// of the IR's).
    let internal isCalledOtherwise (expr: Expression) =
        match expr with
        | :? MethodCallExpression as call when call.Method.DeclaringType = typeof<System.Linq.Enumerable> ->
            match call.Method.Name, call.Arguments.Count with
            | ("First" | "Last"), 2
            | ("Single" | "SingleOrDefault" | "LongCount" | "TakeWhile" | "SkipWhile" | "MinBy" | "MaxBy" | "Zip"), _ -> true
            | ("Select" | "Where"), 2 -> call.Arguments.[1].Type.GetMethod("Invoke") |> fun invoke -> not (isNull invoke) && invoke.GetParameters().Length = 2
            | _ -> false
        | _ -> false

    /// The type a number or a time the engine makes more of is held as, whatever the columns it is made of are (a decimal's places, a time's unit); None: as it comes.
    let internal heldAs (t: Type) : LogicalType option =
        let core = ClrTypeHelper.UnwrapCoreType t
        if core.IsEnum || core = typeof<string> || core = typeof<char> || core = typeof<bool> || core = typeof<Guid> || not (ClrTypeHelper.IsScalarType t) then None
        else LogicalTypes.tryOfClrType t

    /// A collection the query has captured (an array, a list, a set; no query, whose rows are of now only): its items.
    let internal captured (list: Expression) : (Type * System.Collections.IEnumerable) option =
        let list = unwrapSpanOrArray list
        match ClrTypeHelper.TryGetEnumerableElementType list.Type with
        | null -> None
        | element when ClrTypeHelper.IsScalarType element ->
            match PartialEvaluator.tryEvaluate list with
            | Some(:? System.Linq.IQueryable) -> None
            | Some(:? System.Collections.IEnumerable as items) -> Some(element, items)
            | _ -> None
        | _ -> None

    /// A list of the row's; one the query has captured is written out of its items.
    let internal listOrWritten (eval: ScalarExprEvaluator) (ctx: TranslationContext) (list: Expression) : ScalarExpr option =
        match captured list with
        | Some(element, items) -> eval ctx (Expression.NewArrayInit(element, [ for item in items -> Expression.Constant(item, element) :> Expression ]))
        | None -> eval ctx list |> Option.map (asElements (unwrapSpanOrArray list).Type)

    /// What `body` makes of a value it reads as `Column ""`, and of nothing else: however often it does, the value is written once.
    let internal once (value: ScalarExpr) (body: ScalarExpr) : ScalarExpr =
        let only = ScalarExpr.Function(ScalarFunction.ListOf, [ value ], LogicalTypes.ListOfUnknown)
        ScalarExpr.Function(ScalarFunction.ListGet, [ ScalarExpr.Function(ScalarFunction.ListEval, [ only; body ], LogicalTypes.ListOfUnknown); ScalarExpr.Literal(LiteralValue.Int64 0L) ], LogicalType.Unknown)

    let rec internal translateListInvocation
        (eval: ScalarExprEvaluator)
        (ctx: TranslationContext)
        (expr: Expression)
        (invocation: ListInvocation)
        : ScalarExpr option =
        let t1 expr = eval ctx expr

        let t2 e1 e2 =
            match eval ctx e1, eval ctx e2 with
            | Some l, Some r -> Some(l, r)
            | _ -> None

        // The list a target is: a byte[]'s bytes.
        let elementsOf (target: Expression) = t1 target |> Option.map (asElements (unwrapSpanOrArray target).Type)
        let elementsAnd (target: Expression) (other: Expression) = t2 target other |> Option.map (fun (t, o) -> asElements (unwrapSpanOrArray target).Type t, o)

        let listOrWritten = listOrWritten eval ctx
        let listsAnd (target: Expression) (other: Expression) = Option.map2 (fun t o -> t, o) (listOrWritten target) (listOrWritten other)
        // The items of a list that a captured collection holds (or does not hold), each once: they are looked up in the
        // collection, of which no list is made for each row.
        let lookedUp (target: Expression) (isHeld: bool) (element: Type) (items: System.Collections.IEnumerable) =
            let item = Expression.Parameter(element, "item")
            let held = Expression.Call(typeof<System.Linq.Enumerable>, "Contains", [| element |], Expression.Constant(items, typedefof<System.Collections.Generic.IEnumerable<_>>.MakeGenericType element), item)
            let test = Expression.Lambda((if isHeld then held :> Expression else Expression.Not held), item)
            let kept = Expression.Call(typeof<System.Linq.Enumerable>, "Where", [| element |], unwrapSpanOrArray target, test)
            eval ctx (Expression.Call(typeof<System.Linq.Enumerable>, "Distinct", [| element |], kept))

        let targetOf =
            function
            | ListLen t | ListContains(t, _) | ListGet(t, _) | ListItemOr(t, _, _) | ListFirst t | ListLast t | ListSum t | ListMean t | ListMin t
            | ListMax t | ListJoin(t, _) | ListHead(t, _) | ListTail(t, _) | ListSlice(t, _, _) | ListUnique t | ListReverse t
            | ListSort(t, _) | ListSetIntersection(t, _) | ListSetUnion(t, _) | ListSetDifference(t, _) | ListAny(t, _)
            | ListAll(t, _) | ListCount(t, _) | ListSelect(t, _) | ListWhere(t, _) | ListSequenceEqual(t, _) | ListSingle t | ListSingleOr(t, _)
            | ListWhile(t, _, _) | ListExtremeBy(t, _, _) -> t
            | ListZipped(targets, _) -> targets.Head
        // Characters the engine keeps as text (`s.Take(2)`): counted by their characters; any other list operation is not one
        // of text, so the expression is left to a callback.
        // The text a target is: `s.ToCharArray()` and `s` seen as a sequence of chars (an F# `Seq.exists p s`) count as `s`.
        let textOf (target: Expression) =
            match target with
            | MethodCall(m, s, []) when m.Name = "ToCharArray" && m.DeclaringType = typeof<string> -> s
            | :? UnaryExpression as u when u.NodeType = ExpressionType.Convert && u.Operand.Type = typeof<string> -> u.Operand
            | _ -> target
        // Predicates and Distinct over a text read its characters (code points, as the engine counts text), which it splits
        // the text into; a list is itself.
        let readsCharacters =
            function
            | ListAny(t, Some _) | ListAll(t, _) | ListCount(t, _) | ListUnique t -> (textOf t).Type = typeof<string>
            | _ -> false
        let listOf (target: Expression) =
            let target = textOf target
            if target.Type = typeof<string> then
                t1 target
                |> Option.map (fun text ->
                    ScalarExpr.Function(ScalarFunction.StrSplit, [ text; ScalarExpr.Literal(LiteralValue.String ""); ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.ListOfUnknown))
            else
                elementsOf target
        let lengthOfText (target: Expression) =
            t1 (textOf target) |> Option.map (fun t -> ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.LenChars, [ t ], LogicalTypes.UInt32), LogicalTypes.Int32, false))

        let int64 (n: int64) = ScalarExpr.Literal(LiteralValue.Int64 n)
        let isFalse = ScalarExpr.Literal(LiteralValue.Bool false)
        let lengthOf (list: ScalarExpr) = ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.ListLen, [ list ], LogicalTypes.UInt32), LogicalTypes.Int64, false)
        let itemAt (list: ScalarExpr) (index: ScalarExpr) = ScalarExpr.Function(ScalarFunction.ListGet, [ list; index ], LogicalType.Unknown)
        // Lists side by side, each under a name the function of their items reads it by.
        let sideBySide (lists: (string * ScalarExpr) list) =
            ScalarExpr.Function(ScalarFunction.ListZip true, [ for name, list in lists -> ScalarExpr.Alias(list, name) ], LogicalTypes.ListOfUnknown)
        // What a function makes of parts of a struct, which its parameters are.
        let ofParts (parts: ScalarExpr list) (lam: LambdaExpression) =
            let read = TranslationContext.Fold([ for parameter, part in Seq.zip lam.Parameters parts -> parameter.Name, part ], ctx)
            eval read lam.Body |> Option.filter (LogicalPlanOps.subqueryReadsElement >> not)
        // What a function of an item and its index gives, read of the struct of the item and its number: the parts a fold has too.
        let itemPart = ScalarExprOps.foldPart ScalarExprOps.FoldItem LogicalType.Unknown
        let numberPart = ScalarExprOps.foldPart ScalarExprOps.FoldNumber LogicalTypes.Int64
        let ofNumbered (lam: LambdaExpression) = ofParts [ itemPart; ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Subtract, numberPart, int64 1L), LogicalTypes.Int32, false) ] lam
        let numbered (list: ScalarExpr) =
            let zipped (list: ScalarExpr) = sideBySide [ ScalarExprOps.FoldItem, list; ScalarExprOps.FoldNumber, ScalarExpr.Function(ScalarFunction.ListNumbers, [ list ], LogicalTypes.ListOfUnknown) ]
            match list with
            | ScalarExpr.Column _ -> zipped list
            | _ -> once list (zipped (ScalarExpr.Column ""))
        let ofItem (lam: LambdaExpression) =
            eval (TranslationContext.ListElement(lam.Parameters.[0].Name, ctx)) lam.Body |> Option.filter (LogicalPlanOps.subqueryReadsElement >> not)
        // How many items there are before the first for which `test` of the predicate's answer is not true. A predicate that may fail is asked of no item
        // behind that one, which .NET does not ask it of either: the items are gone through one after another then.
        let before (list: ScalarExpr) (lam: LambdaExpression) (test: ScalarExpr -> ScalarExpr) =
            ofNumbered lam
            |> Option.bind (fun answer ->
                if ScalarExprOps.raises answer then
                    let count = ScalarExprOps.foldPart ScalarExprOps.FoldState LogicalTypes.Int64
                    let isNext = ScalarExpr.Binary(BinaryOp.Eq, count, ScalarExpr.Binary(BinaryOp.Subtract, numberPart, int64 1L))
                    Some(ScalarExprOps.listFold list (Some(int64 0L)) LogicalTypes.Int64 (ScalarExpr.Conditional(isNext, ScalarExpr.Conditional(test answer, numberPart, count), count)))
                else
                    let answers =
                        if lam.Parameters.Count = 2 then Some(ScalarExpr.Function(ScalarFunction.ListEval, [ numbered list; test answer ], LogicalTypes.ListOfUnknown))
                        else ofItem lam |> Option.map (fun answer -> ScalarExpr.Function(ScalarFunction.ListEval, [ list; test answer ], LogicalTypes.ListOfUnknown))
                    answers
                    |> Option.map (fun answers ->
                        let first = ScalarExpr.Function(ScalarFunction.ListPosition, [ answers; isFalse ], LogicalTypes.Int64)
                        ScalarExpr.Coalesce [ ScalarExpr.Binary(BinaryOp.Subtract, first, int64 1L); lengthOf list ]))
        // Of a list filtered by a predicate that may fail the first item: the list, and where in it that item is.
        let firstWhere (target: Expression) =
            match target with
            | MethodCall(m, null, [ source; AsLambda lam ]) when m.Name = "Where" && m.DeclaringType = typeof<System.Linq.Enumerable> && managedEngine () && isListContainer source.Type ->
                if ofNumbered lam |> Option.exists ScalarExprOps.raises then
                    elementsOf source
                    |> Option.bind (fun list ->
                        before list lam (fun holds -> ScalarExpr.Conditional(ScalarExpr.Coalesce [ holds; isFalse ], isFalse, ScalarExpr.Literal(LiteralValue.Bool true)))
                        |> Option.map (fun index -> list, index))
                else None
            | _ -> None
        // The item there is, or where `isMissing` the value given (None: the default of the items' type).
        let itemOr (element: Type) (isMissing: ScalarExpr) (item: ScalarExpr) (otherwise: Expression option) =
            let struct (_, optional) = ClrTypeHelper.GetOptionalInfo element
            match otherwise with
            // (An item that is not there is null.)
            | None when NullSemantics.isNullableClrType element || optional <> OptionalKind.None -> Some item
            // No list at all is no empty one: its item is null, as `First()` of it is.
            | None when ClrTypeHelper.IsScalarType element && not element.IsEnum ->
                eval ctx (Expression.Constant(Activator.CreateInstance element, element)) |> Option.map (fun value -> ScalarExpr.Conditional(isMissing, value, item))
            | None -> None
            | Some given -> t1 given |> Option.map (fun value -> ScalarExpr.Conditional(isMissing, value, item))
        // (An index below 0 names no item.)
        let single (list: ScalarExpr) = itemAt list (ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, lengthOf list, int64 1L), int64 0L, int64 -1L))
        // The list of what a function gives for each item. A key of an enum is its number, by which .NET orders them.
        let keysOf (target: Expression) (lam: LambdaExpression) =
            let core = ClrTypeHelper.UnwrapCoreType lam.ReturnType
            let body =
                if not core.IsEnum then lam.Body
                else
                    let number = Enum.GetUnderlyingType core
                    Expression.Convert(lam.Body, (if core = lam.ReturnType then number else typedefof<Nullable<_>>.MakeGenericType number))
            Expression.Call(typeof<System.Linq.Enumerable>, "Select", [| lam.Parameters.[0].Type; body.Type |], target, Expression.Lambda(body, lam.Parameters)) :> Expression
        // (.NET's LongCount is a long.)
        let counted = if expr.Type = typeof<int64> then LogicalTypes.Int64 else LogicalTypes.Int32

        match invocation with
        | ListLen target when StringTemporalTranslator.isTextChars (textOf target) -> lengthOfText target
        | ListAny(target, None) when StringTemporalTranslator.isTextChars (textOf target) ->
            lengthOfText target |> Option.map (fun n -> ScalarExpr.Binary(BinaryOp.Gt, n, ScalarExpr.Literal(LiteralValue.Int32 0)))
        | other when StringTemporalTranslator.isTextChars (textOf (targetOf other)) && not (readsCharacters other) -> None
        // C# Length / Count are ints (the engine counts in u32, which cannot be negated).
        | ListLen target ->
            elementsOf target |> Option.map (fun t -> ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.ListLen, [ t ], LogicalTypes.UInt32), counted, false))
        | ListContains(target, itemExpr) ->
            match elementsAnd target itemExpr with
            | Some(t, item) -> Some(ScalarExpr.Function(ScalarFunction.ListContains(NullSemantics.nullKeysMatch ()), [ t; item ], LogicalTypes.Boolean))
            | None ->
                // Check if target is an in-memory collection (IN predicate: item IN target)
                option {
                    let! itemS = t1 itemExpr
                    let unwrapped = unwrapSpanOrArray target
                    let! evaluated = PartialEvaluator.tryEvaluate unwrapped

                    match evaluated with
                    | :? System.Collections.IEnumerable as coll when coll.GetType() <> typeof<string> ->
                        let elemType = ClrTypeHelper.TryGetEnumerableElementType(coll.GetType())
                        if not (isNull elemType) && ClrTypeHelper.IsScalarType elemType then
                            // A query's rows are read into the plan, which holds for the data of now only.
                            if coll :? System.Linq.IQueryable then CompilationScope.Current.EvaluatedAtCompile <- true
                            return NullSemantics.inCollection itemS coll elemType
                        else
                            return! None
                    | _ -> return! None
                }
        | ListGet(target, indexExpr) ->
            elementsAnd target indexExpr
            |> Option.map (fun (t, idx) -> ScalarExpr.Function(ScalarFunction.ListGet, [ t; idx ], LogicalType.Unknown))
        | ListFirst target ->
            match firstWhere target with
            | Some(list, index) -> Some(itemAt list index)
            | None -> elementsOf target |> Option.map (fun t -> itemAt t (ScalarExpr.Literal(LiteralValue.Int32 0)))
        | ListLast target ->
            elementsOf target
            |> Option.map (fun t ->
                // The item at the list's length less one: an index is counted from 0, and one below 0 names no item.
                let last = ScalarExpr.Binary(BinaryOp.Subtract, ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.ListLen, [ t ], LogicalTypes.UInt32), LogicalTypes.Int64, false), ScalarExpr.Literal(LiteralValue.Int64 1L))
                ScalarExpr.Function(ScalarFunction.ListGet, [ t; last ], LogicalType.Unknown))
        | ListItemOr(target, place, otherwise) ->
            option {
                let! element = Option.ofObj (ClrTypeHelper.TryGetEnumerableElementType (unwrapSpanOrArray target).Type)
                let found = match place with ListPlace.First -> firstWhere target | _ -> None
                let! list = match found with Some(list, _) -> Some list | None -> elementsOf target
                let length = lengthOf list
                let! index, isMissing =
                    match place with
                    | ListPlace.First ->
                        match found with
                        | Some(_, index) -> Some(index, ScalarExpr.Binary(BinaryOp.Eq, index, length))
                        | None -> Some(int64 0L, ScalarExpr.Binary(BinaryOp.Eq, length, int64 0L))
                    | ListPlace.Last -> Some(ScalarExpr.Binary(BinaryOp.Subtract, length, int64 1L), ScalarExpr.Binary(BinaryOp.Eq, length, int64 0L))
                    | ListPlace.At index ->
                        t1 index
                        |> Option.map (fun i ->
                            i, ScalarExpr.Binary(BinaryOp.Or, ScalarExpr.Binary(BinaryOp.Lt, i, int64 0L), ScalarExpr.Binary(BinaryOp.GtEq, i, length)))
                return! itemOr element isMissing (itemAt list index) otherwise
            }
        // .NET's Sum of int and long items is checked: the items are summed in a type that holds every such sum (Int64 for
        // int, DECIMAL(38,0) for long) and the total narrowed back by CheckedNarrow, as a group's Sum is (SEMANTICS.md,
        // Checked sums).
        | ListSum target ->
            elementsOf target
            |> Option.map (fun t ->
                let wide =
                    match ClrTypeHelper.TryGetEnumerableElementType (unwrapSpanOrArray target).Type with
                    | null -> None
                    | element ->
                        match ClrTypeHelper.UnwrapCoreType element with
                        | e when e = typeof<int> -> Some(LogicalTypes.Int64, LogicalTypes.Int32)
                        | e when e = typeof<int64> -> Some(LogicalTypes.decimalOf 38 0, LogicalTypes.Int64)
                        | _ -> None
                match wide with
                | Some(wide, summed) ->
                    ScalarExpr.Function(ScalarFunction.ListSum, [ ScalarExpr.Cast(t, LogicalType.ListOf wide, false) ], wide)
                    |> ScalarExprOps.checkedNarrow summed ScalarExprOps.unguarded
                | None -> ScalarExpr.Function(ScalarFunction.ListSum, [ t ], LogicalType.Unknown))
        | ListMean target ->
            let isDecimal =
                match ClrTypeHelper.TryGetEnumerableElementType (unwrapSpanOrArray target).Type with
                | null -> false
                | element -> ClrTypeHelper.UnwrapCoreType element = typeof<decimal>
            // (Of decimals: one, written as their sum over their count once their places are known, EnumResolution.)
            let mean = if isDecimal && managedEngine () then LogicalTypes.decimalOf 38 18 else LogicalTypes.Float64
            elementsOf target |> Option.map (fun t -> ScalarExpr.Function(ScalarFunction.ListMean, [ t ], mean))
        // .NET's Min of floating values is NaN as soon as one is; the engine's min of a list passes NaN over.
        | ListMin target ->
            elementsOf target
            |> Option.map (fun t ->
                let least = ScalarExpr.Function(ScalarFunction.ListMin, [ t ], LogicalType.Unknown)
                let nan =
                    match ClrTypeHelper.TryGetEnumerableElementType target.Type with
                    | null -> None
                    | element ->
                        match ClrTypeHelper.UnwrapCoreType element with
                        | e when e = typeof<float> -> Some(LiteralValue.Float64 Double.NaN)
                        | e when e = typeof<float32> -> Some(LiteralValue.Float32 Single.NaN)
                        | _ -> None
                match nan with
                | Some nan ->
                    let holdsNaN = ScalarExpr.Function(ScalarFunction.ListAny, [ t; ScalarExpr.Unary(UnaryOp.IsNan, ScalarExpr.Column "") ], LogicalTypes.Boolean)
                    ScalarExpr.Conditional(holdsNaN, ScalarExpr.Literal nan, least)
                | None -> least)
        | ListMax target -> elementsOf target |> Option.map (fun t -> ScalarExpr.Function(ScalarFunction.ListMax, [ t ], LogicalType.Unknown))

        | ListJoin(target, separatorExpr) ->
            let sepOpt =
                match PartialEvaluator.tryEvaluate separatorExpr with
                | Some(:? string as sep) -> Some sep
                | Some(:? char as sep) -> Some(string sep)
                | _ -> None

            match unwrap target with
            | :? NewArrayExpression as nae when nae.NodeType = ExpressionType.NewArrayInit ->
                match sepOpt with
                | Some sep ->
                    let items = nae.Expressions |> Seq.toList
                    let itemExprs = items |> List.choose (eval ctx)
                    if itemExprs.Length = items.Length && not itemExprs.IsEmpty then
                        Some(ScalarExpr.Function(ScalarFunction.ConcatString, ScalarExpr.Literal(LiteralValue.String sep) :: itemExprs, LogicalTypes.String))
                    else
                        None
                | None -> None
            | _ ->
                match elementsOf target, sepOpt with
                | Some t, Some sep -> Some(ScalarExpr.Function(ScalarFunction.ListJoin false, [ t; ScalarExpr.Literal(LiteralValue.String sep) ], LogicalTypes.String))
                | _ -> None

        | ListHead(target, countExpr) -> elementsAnd target countExpr |> Option.map (fun (t, c) -> ScalarExpr.Function(ScalarFunction.ListHead, [ t; elementCount c ], LogicalTypes.ListOfUnknown))
        | ListTail(target, countExpr) -> elementsAnd target countExpr |> Option.map (fun (t, c) -> ScalarExpr.Function(ScalarFunction.ListTail, [ t; elementCount c ], LogicalTypes.ListOfUnknown))

        | ListSlice(target, offsetExpr, lengthOpt) ->
            match elementsAnd target offsetExpr with
            | Some(t, offset) ->
                let offset = elementCount offset
                match lengthOpt with
                | Some lenExpr -> t1 lenExpr |> Option.map (fun len -> ScalarExpr.Function(ScalarFunction.ListSlice, [ t; offset; len ], LogicalTypes.ListOfUnknown))
                | None -> Some(ScalarExpr.Function(ScalarFunction.ListSlice, [ t; offset; ScalarExpr.Literal(LiteralValue.Int64 Int64.MaxValue) ], LogicalTypes.ListOfUnknown))
            | None -> None

        | ListUnique target ->
            listOf target |> Option.map (fun t -> ScalarExpr.Function(ScalarFunction.ListUnique, [ t ], LogicalTypes.ListOfUnknown))
        | ListReverse target ->
            elementsOf target |> Option.map (fun t -> ScalarExpr.Function(ScalarFunction.ListReverse, [ t ], LogicalTypes.ListOfUnknown))
        | ListSort(target, descending) ->
            elementsOf target
            |> Option.map (fun t -> ScalarExpr.Function(ScalarFunction.ListSort, [ t; ScalarExpr.Literal(LiteralValue.Bool descending) ], LogicalTypes.ListOfUnknown))

        | ListSetIntersection(target, otherExpr) when (captured target).IsNone && (captured otherExpr).IsSome -> (captured otherExpr).Value ||> lookedUp target true
        | ListSetDifference(target, otherExpr) when (captured target).IsNone && (captured otherExpr).IsSome -> (captured otherExpr).Value ||> lookedUp target false
        | ListSetIntersection(target, otherExpr) -> listsAnd target otherExpr |> Option.map (fun (t, o) -> ScalarExpr.Function(ScalarFunction.ListIntersection, [ t; o ], LogicalTypes.ListOfUnknown))
        | ListSetUnion(target, otherExpr) -> listsAnd target otherExpr |> Option.map (fun (t, o) -> ScalarExpr.Function(ScalarFunction.ListUnion, [ t; o ], LogicalTypes.ListOfUnknown))
        | ListSetDifference(target, otherExpr) -> listsAnd target otherExpr |> Option.map (fun (t, o) -> ScalarExpr.Function(ScalarFunction.ListDifference, [ t; o ], LogicalTypes.ListOfUnknown))

        | ListAny(target, None) ->
            elementsOf target
            |> Option.map (fun t ->
                let len = ScalarExpr.Function(ScalarFunction.ListLen, [ t ], LogicalTypes.UInt32)
                ScalarExpr.Binary(BinaryOp.Gt, len, ScalarExpr.Literal(LiteralValue.Int32 0)))

        | ListAny(target, Some lam) when lam.Parameters.Count = 1 ->
            match listOf target with
            | Some t ->
                let innerCtx = TranslationContext.ListElement(lam.Parameters.[0].Name, ctx)
                eval innerCtx lam.Body
                |> Option.filter (LogicalPlanOps.subqueryReadsElement >> not)
                |> Option.map (fun innerCond -> ScalarExpr.Function(ScalarFunction.ListAny, [ t; innerCond ], LogicalTypes.Boolean))
            | None -> None
        | ListAny _ -> None

        | ListAll(target, lam) when lam.Parameters.Count = 1 ->
            match listOf target with
            | Some t ->
                let innerCtx = TranslationContext.ListElement(lam.Parameters.[0].Name, ctx)
                eval innerCtx lam.Body
                |> Option.filter (LogicalPlanOps.subqueryReadsElement >> not)
                |> Option.map (fun innerCond -> ScalarExpr.Function(ScalarFunction.ListAll, [ t; innerCond ], LogicalTypes.Boolean))
            | None -> None
        | ListAll _ -> None

        // The elements the predicate holds for, counted: a null answer counts as false.
        | ListCount(target, lam) when lam.Parameters.Count = 1 ->
            match listOf target with
            | Some t ->
                let innerCtx = TranslationContext.ListElement(lam.Parameters.[0].Name, ctx)
                eval innerCtx lam.Body
                |> Option.filter (LogicalPlanOps.subqueryReadsElement >> not)
                |> Option.map (fun condition ->
                    let ones = ScalarExpr.Cast(ScalarExpr.Coalesce [ condition; ScalarExpr.Literal(LiteralValue.Bool false) ], LogicalTypes.Int32, false)
                    let held = ScalarExpr.Function(ScalarFunction.ListSum, [ ScalarExpr.Function(ScalarFunction.ListEval, [ t; ones ], LogicalTypes.ListOfUnknown) ], LogicalType.Unknown)
                    ScalarExpr.Cast(held, counted, false))
            | None -> None
        | ListCount _ -> None

        | ListSingle target -> elementsOf target |> Option.map single
        | ListSingleOr(target, otherwise) ->
            match Option.ofObj (ClrTypeHelper.TryGetEnumerableElementType target.Type), elementsOf target with
            | Some element, Some list -> itemOr element (ScalarExpr.Binary(BinaryOp.Eq, lengthOf list, int64 0L)) (single list) otherwise
            | _ -> None
        | ListWhile(target, lam, skipped) ->
            elementsOf target
            |> Option.bind (fun list ->
                before list lam (fun holds -> ScalarExpr.Coalesce [ holds; isFalse ])
                |> Option.map (fun count ->
                    if skipped then ScalarExpr.Function(ScalarFunction.ListSlice, [ list; count; int64 Int64.MaxValue ], LogicalTypes.ListOfUnknown)
                    else ScalarExpr.Function(ScalarFunction.ListHead, [ list; count ], LogicalTypes.ListOfUnknown)))
        // The item at the place of the least key, by the rule of a list's Min and Max (a NaN the least, nulls passed over): where every key is null, that is
        // the first item, as in .NET.
        | ListExtremeBy(target, lam, greatest) ->
            let keys = keysOf target lam
            match elementsOf target, eval ctx keys, translateListInvocation eval ctx keys (if greatest then ListMax keys else ListMin keys) with
            | Some list, Some keys, Some extreme ->
                Some(itemAt list (ScalarExpr.Binary(BinaryOp.Subtract, ScalarExpr.Function(ScalarFunction.ListPosition, [ keys; extreme ], LogicalTypes.Int64), int64 1L)))
            | _ -> None
        | ListZipped(targets, selector) ->
            let lists = targets |> List.choose listOrWritten
            if lists.Length < targets.Length then None
            else
                let names = [ for i in 1 .. lists.Length -> $"Item{i}" ]
                // A null list beside another has no items there, and .NET no answer: a null count, which one of them has, leaves no list.
                let counts = lists |> List.map lengthOf |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.Add, a, b))
                let zipped = ScalarExpr.Function(ScalarFunction.ListHead, [ sideBySide (List.zip names lists); counts ], LogicalTypes.ListOfUnknown)
                match selector with
                | None -> Some zipped
                | Some lam ->
                    ofParts [ for name in names -> ScalarExprOps.foldPart name LogicalType.Unknown ] lam
                    |> Option.map (fun made -> ScalarExpr.Function(ScalarFunction.ListEval, [ zipped; made ], LogicalTypes.ListOfUnknown))

        | ListSelect(target, lam) when lam.Parameters.Count = 2 ->
            Option.map2 (fun list made -> ScalarExpr.Function(ScalarFunction.ListEval, [ numbered list; made ], LogicalTypes.ListOfUnknown)) (elementsOf target) (ofNumbered lam)
        | ListWhere(target, lam) when lam.Parameters.Count = 2 ->
            Option.map2
                (fun list condition ->
                    let kept = ScalarExpr.Function(ScalarFunction.ListFilter, [ numbered list; condition ], LogicalTypes.ListOfUnknown)
                    ScalarExpr.Function(ScalarFunction.ListEval, [ kept; itemPart ], LogicalTypes.ListOfUnknown))
                (elementsOf target) (ofNumbered lam)

        | ListSelect(target, lam) when lam.Parameters.Count = 1 ->
            match elementsOf target with
            | Some t ->
                let innerCtx = TranslationContext.ListElement(lam.Parameters.[0].Name, ctx)
                eval innerCtx lam.Body
                |> Option.filter (LogicalPlanOps.subqueryReadsElement >> not)
                |> Option.map (fun mapperExpr -> ScalarExpr.Function(ScalarFunction.ListEval, [ t; mapperExpr ], LogicalTypes.ListOfUnknown))
            | None -> None
        | ListSelect _ -> None

        // The elements a predicate holds for (a null answer: not), of a list; a text's characters are not a list here.
        | ListWhere(target, lam) when lam.Parameters.Count = 1 && (textOf target).Type <> typeof<string> ->
            match elementsOf target with
            | Some t ->
                let innerCtx = TranslationContext.ListElement(lam.Parameters.[0].Name, ctx)
                eval innerCtx lam.Body
                |> Option.filter (LogicalPlanOps.subqueryReadsElement >> not)
                |> Option.map (fun condition -> ScalarExpr.Function(ScalarFunction.ListFilter, [ t; condition ], LogicalTypes.ListOfUnknown))
            | None -> None
        | ListWhere _ -> None

        // Lists, or two byte[]'s binary values, equal as values. Bytes of the query's own (a constant) are compared as their
        // hexadecimal text, which the IR has a literal for.
        | ListSequenceEqual(target, otherExpr) ->
            let hex (bytes: ScalarExpr) = ScalarExpr.Function(ScalarFunction.HexEncode, [ bytes ], LogicalTypes.String)
            match (unwrapSpanOrArray target).Type = typeof<byte[]>, PartialEvaluator.tryEvaluate otherExpr with
            | true, Some(:? (byte[]) as constant) ->
                t1 target |> Option.map (fun t -> ScalarExpr.Binary(BinaryOp.Eq, hex t, ScalarExpr.Literal(LiteralValue.String((Convert.ToHexString constant).ToLowerInvariant()))))
            | true, _ -> t2 target otherExpr |> Option.map (fun (t, o) -> ScalarExpr.Binary(BinaryOp.Eq, t, o))
            | _ -> listsAnd target otherExpr |> Option.map (fun (t, o) -> ScalarExpr.Binary(BinaryOp.Eq, t, o))

