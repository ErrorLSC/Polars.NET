namespace Kaminari.Samidare

open System
open System.Collections.Generic
open System.Linq
open System.Linq.Expressions
open System.Reflection
open Microsoft.FSharp.Quotations

module internal FSharpAst =

    let private unwrapQuote (e: Expression) =
        match e with
        | null -> null
        | :? UnaryExpression as u when u.NodeType = ExpressionType.Quote || u.NodeType = ExpressionType.Convert ->
            u.Operand
        | other -> other

    /// Visitor that replaces parameter expressions by reference
    type private ParameterReplacer(paramMap: Dictionary<ParameterExpression, Expression>) =
        inherit ExpressionVisitor()

        override this.VisitParameter(node: ParameterExpression) =
            match paramMap.TryGetValue node with
            | true, replacement -> replacement
            | false, _ -> base.VisitParameter node

    /// Visitor that replaces expressions matching keys structurally
    type private StructuralExpressionReplacer(exprMap: Dictionary<Expression, Expression>) =
        inherit ExpressionVisitor()

        override this.Visit(node: Expression) =
            if isNull node then
                null
            else
                match exprMap.TryGetValue node with
                | true, replacement -> replacement
                | false, _ ->
                    let unwrapped = unwrapQuote node
                    if not (obj.ReferenceEquals(unwrapped, node)) then
                        match exprMap.TryGetValue unwrapped with
                        | true, replacement -> replacement
                        | false, _ -> base.Visit node
                    else
                        base.Visit node

    let private queryableGroupBy3Method =
        typeof<Queryable>.GetMethods(BindingFlags.Public ||| BindingFlags.Static)
        |> Array.find (fun m ->
            m.Name = "GroupBy"
            && m.GetGenericArguments().Length = 3
            && m.GetParameters().Length = 3)

    let private queryableGroupJoin5Method =
        typeof<Queryable>.GetMethods(BindingFlags.Public ||| BindingFlags.Static)
        |> Array.find (fun m ->
            m.Name = "GroupJoin"
            && m.GetGenericArguments().Length = 4
            && m.GetParameters().Length = 5)

    let private queryableGroupJoin6Method =
        typeof<Queryable>.GetMethods(BindingFlags.Public ||| BindingFlags.Static)
        |> Array.find (fun m ->
            m.Name = "GroupJoin"
            && m.GetGenericArguments().Length = 4
            && m.GetParameters().Length = 6)

    let private leafExpressionConverterType =
        typeof<int option>.Assembly.GetType "Microsoft.FSharp.Linq.RuntimeHelpers.LeafExpressionConverter"

    let private convEnvType =
        typeof<int option>.Assembly.GetType "Microsoft.FSharp.Linq.RuntimeHelpers.LeafExpressionConverter+ConvEnv"

    let private convEnvCtor =
        if isNull convEnvType then null
        else
            let ctors = convEnvType.GetConstructors(BindingFlags.Public ||| BindingFlags.NonPublic ||| BindingFlags.Instance)
            if ctors.Length > 0 then ctors.[0] else null

    let private convExprMethod =
        if isNull leafExpressionConverterType then null
        else
            leafExpressionConverterType.GetMethod(
                "ConvExprToLinqInContext",
                BindingFlags.Public ||| BindingFlags.NonPublic ||| BindingFlags.Static
            )

    let private convEnvInvoker: (obj -> obj) =
        if isNull convEnvCtor then fun _ -> null
        else
            try
                let param = Expression.Parameter(typeof<obj>, "varMap")
                let ctorParamType = convEnvCtor.GetParameters().[0].ParameterType
                let castParam = Expression.Convert(param, ctorParamType)
                let newExpr = Expression.New(convEnvCtor, [| castParam :> Expression |])
                let lambda = Expression.Lambda<Func<obj, obj>>(Expression.Convert(newExpr, typeof<obj>), [| param |])
                let compiled = lambda.Compile()
                fun (varMap: obj) -> compiled.Invoke varMap
            with _ ->
                fun (varMap: obj) -> convEnvCtor.Invoke [| varMap |]

    let private convExprInvoker: (obj -> obj -> Expression) =
        if isNull convExprMethod then fun _ _ -> null
        else
            try
                let pEnv = Expression.Parameter(typeof<obj>, "env")
                let pQ = Expression.Parameter(typeof<obj>, "q")
                let methodParamTypes = convExprMethod.GetParameters()
                let castEnv = Expression.Convert(pEnv, methodParamTypes.[0].ParameterType)
                let castQ = Expression.Convert(pQ, methodParamTypes.[1].ParameterType)
                let callExpr = Expression.Call(convExprMethod, [| castEnv :> Expression; castQ :> Expression |])
                let lambda = Expression.Lambda<Func<obj, obj, Expression>>(callExpr, [| pEnv; pQ |])
                let compiled = lambda.Compile()
                fun (env: obj) (q: obj) -> compiled.Invoke(env, q)
            with _ ->
                fun (env: obj) (q: obj) -> convExprMethod.Invoke(null, [| env; q |]) :?> Expression

    let private tryRewriteQuotationToLambda (mc: MethodCallExpression) : Expression option =
        if mc.Method.Name = "QuotationToLambdaExpression" && mc.Arguments.Count = 1 then
            let arg = unwrapQuote mc.Arguments.[0]
            match arg with
            | :? MethodCallExpression as subMc when (subMc.Method.Name = "SubstHelper" || subMc.Method.Name = "SubstHelperRaw") && subMc.Arguments.Count = 3 ->
                try
                    let qExpr = subMc.Arguments.[0]
                    let varsExpr = subMc.Arguments.[1]
                    let argsExpr = subMc.Arguments.[2]

                    let q = PartialEvaluator.evaluateSubtree qExpr :?> Expr
                    let vars = PartialEvaluator.evaluateSubtree varsExpr :?> Var array

                    let argExpressions: Expression list =
                        match argsExpr with
                        | :? NewArrayExpression as nae ->
                            nae.Expressions
                            |> Seq.map (fun el ->
                                match unwrapQuote el with
                                | :? UnaryExpression as u when u.NodeType = ExpressionType.Convert || u.NodeType = ExpressionType.ConvertChecked ->
                                    u.Operand
                                | other -> other)
                            |> Seq.toList
                        | _ -> []

                    if vars.Length = argExpressions.Length && not (isNull convEnvCtor) && not (isNull convExprMethod) then
                        let varMap =
                            Seq.zip vars argExpressions
                            |> Seq.map (fun (v, e) -> (v, e))
                            |> Map.ofSeq

                        let env = convEnvInvoker (box varMap)
                        let converted = convExprInvoker env (box q)
                        match converted with
                        | :? LambdaExpression as lam ->
                            Some (Expression.Quote lam :> Expression)
                        | other ->
                            Some other
                    else
                        None
                with _ ->
                    None
            | _ ->
                None
        else
            None

    let private isIdentityPairing (lam: LambdaExpression) : bool =
        if lam.Parameters.Count <> 2 then false
        else
            let p1 = lam.Parameters.[0]
            let p2 = lam.Parameters.[1]
            let isP1 (e: Expression) =
                match ExpressionPatterns.unwrap e with
                | :? ParameterExpression as p -> p = p1
                | _ -> false

            let isP2 (e: Expression) =
                match ExpressionPatterns.unwrap e with
                | :? ParameterExpression as p -> p = p2
                | _ -> false

            match ExpressionPatterns.unwrap lam.Body with
            | :? NewExpression as ne when ne.Arguments.Count = 2 ->
                isP1 ne.Arguments.[0] && isP2 ne.Arguments.[1]
            | :? MemberInitExpression as mie when mie.Bindings.Count = 2 ->
                let b1 = mie.Bindings.[0]
                let b2 = mie.Bindings.[1]
                match b1, b2 with
                | (:? MemberAssignment as ma1), (:? MemberAssignment as ma2) ->
                    ma1.Member.Name = "Item1" && isP1 ma1.Expression && ma2.Member.Name = "Item2" && isP2 ma2.Expression
                    || ma1.Member.Name = "Item2" && isP2 ma1.Expression && ma2.Member.Name = "Item1" && isP1 ma2.Expression
                | _ -> false
            | _ -> false

    type private GroupJoinSelectorSubstitutor(pTuple: ParameterExpression, pOuter: ParameterExpression, pInner: ParameterExpression, rawPairExpr: Expression) =
        inherit ExpressionVisitor()

        override this.VisitParameter(node: ParameterExpression) =
            if node = pTuple then
                rawPairExpr
            else
                base.VisitParameter node

        override this.VisitMember(node: MemberExpression) =
            let visitedExpr = this.Visit node.Expression
            match visitedExpr with
            | :? ParameterExpression as p when p = pTuple ->
                if node.Member.Name = "Item1" || node.Member.Name = "Fst" then
                    pOuter :> Expression
                elif node.Member.Name = "Item2" || node.Member.Name = "Snd" then
                    pInner :> Expression
                else
                    base.VisitMember node
            | _ ->
                if visitedExpr = node.Expression then node :> Expression
                else Expression.MakeMemberAccess(visitedExpr, node.Member) :> Expression

        override this.VisitMethodCall(mc: MethodCallExpression) =
            if (mc.Method.Name = "Fst" || mc.Method.Name = "Snd") && mc.Arguments.Count = 1 then
                match this.Visit mc.Arguments.[0] with
                | :? ParameterExpression as p when p = pTuple ->
                    if mc.Method.Name = "Fst" then pOuter :> Expression else pInner :> Expression
                | _ -> base.VisitMethodCall mc
            elif (mc.Method.Name = "get_Item1" || mc.Method.Name = "get_Item2") && not (isNull mc.Object) && mc.Arguments.Count = 0 then
                match this.Visit mc.Object with
                | :? ParameterExpression as p when p = pTuple ->
                    if mc.Method.Name = "get_Item1" then pOuter :> Expression else pInner :> Expression
                | _ -> base.VisitMethodCall mc
            else
                base.VisitMethodCall mc

    let private extractMemberMap (ne: NewExpression) =
        if isNull ne.Members || ne.Members.Count = 0 then
            ne.Arguments
            |> Seq.mapi (fun i arg ->
                let name =
                    if i = 7 && not (isNull ne.Type) && (ne.Type.Name.StartsWith "Tuple`8" || ne.Type.Name.StartsWith "ValueTuple`8") then
                        "Rest"
                    else
                        $"Item{i + 1}"
                name, arg)
            |> Map.ofSeq
        else
            Seq.zip ne.Members ne.Arguments
            |> Seq.map (fun (m, arg) -> m.Name, arg)
            |> Map.ofSeq

    let private isTupleOrAnon (t: Type) = isTupleOrAnonType t

    /// <summary>
    /// The members an F# anonymous record's construction sets, which F# 11 leaves unnamed (<c>{| a = x; b = y |}</c> as
    /// <c>new &lt;&gt;f__AnonymousType…(x, y)</c> without members): the properties named as the constructor's parameters,
    /// as a C# anonymous type's construction names them. None for any other construction.
    /// </summary>
    let private anonymousRecordMembers (ne: NewExpression) : MemberInfo[] option =
        if not (isNull ne.Members) && ne.Members.Count > 0 || isNull ne.Constructor
           || not (ne.Type.Name.Contains "AnonymousType") || ne.Type.Name.StartsWith "AnonymousObject" then
            None
        else
            let parameters = ne.Constructor.GetParameters()
            let members =
                parameters
                |> Array.map (fun p ->
                    match ne.Type.GetProperty p.Name with
                    | null -> null
                    | property when property.PropertyType = p.ParameterType -> property.GetMethod :> MemberInfo
                    | _ -> null)
            if parameters.Length = ne.Arguments.Count && members |> Array.forall (isNull >> not) then Some members else None

    /// <summary>
    /// A block that only binds values: assignments to its own variables, each assigned once, then its value (of the
    /// block's type). F# 11 binds the parts of a tuple pattern so (<c>fun (a, b) -> …</c> as
    /// <c>Block[a]{ a = t.Item1; Block[b]{ b = t.Item2; … } }</c>), where F# 10 invoked nested lambdas.
    /// </summary>
    let private isLetBlock (block: BlockExpression) =
        let count = block.Expressions.Count
        let assigned = HashSet<ParameterExpression>(HashIdentity.Reference)
        let bindings = Seq.take (count - 1) block.Expressions
        block.Type = block.Expressions.[count - 1].Type
        && block.Expressions.[count - 1].NodeType <> ExpressionType.Assign
        && bindings |> Seq.forall (fun e ->
            match e with
            | :? BinaryExpression as b when b.NodeType = ExpressionType.Assign ->
                match b.Left with
                | :? ParameterExpression as v -> block.Variables.Contains v && assigned.Add v
                | _ -> false
            | _ -> false)
        && assigned.Count = block.Variables.Count

    let private isCoreMethod (declaringType: string) (m: MethodInfo) =
        not (isNull m.DeclaringType) && m.DeclaringType.FullName = "Microsoft.FSharp.Core." + declaringType

    /// The lambda of a function value the query writes out (`FuncConvert.ToFSharpFunc(x => ..)`).
    let private (|FunctionLambda|_|) (e: Expression) =
        match e with
        | :? MethodCallExpression as convert when convert.Method.Name = "ToFSharpFunc" && convert.Arguments.Count = 1 ->
            match unwrapQuote convert.Arguments.[0] with
            | :? LambdaExpression as f when f.Parameters.Count = 1 -> Some f
            | _ -> None
        | _ -> None

    let private applyLambda (f: LambdaExpression) (value: Expression) =
        let bound = Dictionary<ParameterExpression, Expression>(HashIdentity.Reference)
        bound.[f.Parameters.[0]] <- value
        ParameterReplacer(bound).Visit f.Body

    /// <summary>
    /// The members and functions whose body a query can read: those marked <c>[&lt;ReflectedDefinition&gt;]</c>. The
    /// query builder of FSharp.Core expands the functions of modules itself; instance members, properties, and what an
    /// expanded body calls in turn come here as calls.
    /// </summary>
    module private ReflectedMembers =
        let private definitions = System.Collections.Concurrent.ConcurrentDictionary<MethodInfo, (Expr * bool) option>()

        /// The quotation of a method's body, and whether its arguments come as one tuple; None without one.
        let private definition (m: MethodInfo) =
            definitions.GetOrAdd(m, fun m ->
                let declaring = m.DeclaringType
                if isNull declaring || declaring.Assembly = typeof<obj>.Assembly || declaring.Assembly = typeof<int option>.Assembly then
                    None
                // Another type may override it: the body here is not the one the value runs.
                elif m.IsVirtual && not m.IsFinal && not declaring.IsSealed then
                    None
                else
                    match (try Expr.TryGetReflectedDefinition m with _ -> None) with
                    | None -> None
                    | Some body -> Some(body, m.GetParameters().Length > 1))

        let rec private called (e: Expr) : MethodInfo list =
            let here =
                match e with
                | Patterns.Call(_, m, _) -> [ m ]
                | Patterns.PropertyGet(_, p, _) when p.CanRead -> [ p.GetMethod ]
                | _ -> []
            match e with
            | ExprShape.ShapeVar _ -> here
            | ExprShape.ShapeLambda(_, body) -> here @ called body
            | ExprShape.ShapeCombination(_, parts) -> here @ List.collect called parts

        let private expandable = System.Collections.Concurrent.ConcurrentDictionary<MethodInfo, bool>()

        /// Whether a method raises (failwith, raise, invalidArg, ...), which no engine's expression does.
        let private raises (m: MethodInfo) =
            not (isNull m.DeclaringType)
            && m.DeclaringType.FullName = "Microsoft.FSharp.Core.Operators"
            && (match m.Name with
                | "FailWith" | "Raise" | "InvalidArg" | "InvalidOp" | "NullArg" | "Reraise" -> true
                | _ -> false)

        /// Whether a method has a body to put in its place: not one that comes back to itself, which would never end, nor
        /// one that raises, which runs as a callback.
        let isExpandable (m: MethodInfo) =
            expandable.GetOrAdd(m, fun m ->
                match definition m with
                | None -> false
                | Some(body, _) ->
                    let seen = HashSet<MethodInfo>()
                    let rec reaches (methods: MethodInfo list) =
                        methods
                        |> List.exists (fun other ->
                            other = m
                            || raises other
                            || seen.Add other
                               && (match definition other with
                                   | Some(body, _) -> reaches (called body)
                                   | None -> false))
                    not (reaches (called body)))

        /// The items of a tuple pattern over `tuple` as the variables `items` (a member of several arguments takes one
        /// tuple in its quotation).
        let rec private withItems (tuple: Var) (items: Var list) (e: Expr) : Expr =
            match e with
            | Patterns.TupleGet(Patterns.Var v, i) when v = tuple -> Expr.Var items.[i]
            | ExprShape.ShapeVar _ -> e
            | ExprShape.ShapeLambda(v, body) -> Expr.Lambda(v, withItems tuple items body)
            | ExprShape.ShapeCombination(shape, parts) -> ExprShape.RebuildShapeCombination(shape, List.map (withItems tuple items) parts)

        let private lambdas = System.Collections.Concurrent.ConcurrentDictionary<MethodInfo, Expression option>()

        /// The body of a method as a chain of lambdas, one argument each (`this` first); None when it has none, or one
        /// that is no expression tree (a loop, a mutable local).
        let tryLambda (m: MethodInfo) : Expression option =
            lambdas.GetOrAdd(m, fun m ->
            match definition m with
            | Some(body, several) when isExpandable m ->
                let parameters = m.GetParameters()
                let rec curried (e: Expr) =
                    match e with
                    | Patterns.Lambda(v, rest) when several && v.Type.Name.StartsWith "Tuple`" && Microsoft.FSharp.Reflection.FSharpType.IsTuple v.Type
                                                    && Microsoft.FSharp.Reflection.FSharpType.GetTupleElements v.Type = [| for p in parameters -> p.ParameterType |] ->
                        let items = [ for p in parameters -> Var(p.Name, p.ParameterType) ]
                        List.foldBack (fun v e -> Expr.Lambda(v, e)) items (withItems v items rest)
                    // A property, or a method of no arguments, takes a unit.
                    | Patterns.Lambda(v, rest) when v.Type = typeof<unit> && parameters.Length = 0 -> rest
                    | Patterns.Lambda(v, rest) -> Expr.Lambda(v, curried rest)
                    | e -> e
                try Some(Microsoft.FSharp.Linq.RuntimeHelpers.LeafExpressionConverter.QuotationToExpression(curried body)) with _ -> None
            | _ -> None)

    /// Whether an expression reads a lambda's parameter (the query's rows): one that does not is a value, computed once.
    let private readsRows (e: Expression) =
        let mutable found = false
        { new ExpressionVisitor() with
            override _.VisitParameter p =
                found <- true
                p :> Expression }.Visit e
        |> ignore
        found

    /// A call of a `[<ReflectedDefinition>]` member or function over the query's rows, as its body over the arguments.
    let private tryExpandReflected (m: MethodInfo) (args: Expression list) : Expression option =
        if args |> List.exists readsRows && ReflectedMembers.isExpandable m then
            let rec apply (f: Expression) (args: Expression list) =
                match f, args with
                | body, [] -> Some body
                | FunctionLambda f, arg :: rest when f.Parameters.[0].Type.IsAssignableFrom arg.Type -> apply (applyLambda f arg) rest
                | _ -> None
            ReflectedMembers.tryLambda m
            |> Option.bind (fun f -> apply f args)
            |> Option.filter (fun body -> body.Type = m.ReturnType)
        else
            None

    /// LINQ's methods that F#'s Seq functions are rewritten to, by name.
    let private linqMethods =
        let names = set [ "Where"; "Select"; "Any"; "All"; "Sum"; "Average"; "Count"; "Distinct"; "First"; "Last"; "Max"; "Min"; "MaxBy"; "MinBy"; "OrderBy"; "OrderByDescending"; "Take"; "Reverse" ]
        typeof<Enumerable>.GetMethods() |> Array.filter (fun m -> names.Contains m.Name) |> Array.groupBy _.Name |> dict

    /// <summary>
    /// F#'s <c>Seq</c> functions over a sequence (a group: <c>g |> Seq.filter f |> Seq.averageBy h</c>) as the LINQ
    /// methods of the same meaning, which the translators know. Only over functions the query writes out: another function
    /// value stays the call it is. Sums and averages of single values add up in double precision, as LINQ's.
    /// </summary>
    let private tryAsLinqMethod (mc: MethodCallExpression) : Expression option =
        let isOf (modules: string list) =
            not (isNull mc.Method.DeclaringType)
            && modules |> List.exists (fun name -> mc.Method.DeclaringType.FullName = "Microsoft.FSharp.Collections." + name)
        let exists = mc.Method.Name = "Exists" || mc.Method.Name = "ForAll"
        let isString = not (isNull mc.Method.DeclaringType) && mc.Method.DeclaringType.FullName = "Microsoft.FSharp.Core.StringModule"
        // F#'s String.concat is String.Join (a null item an empty text).
        if isString && mc.Method.Name = "Concat" && mc.Arguments.Count = 2 && typeof<seq<string>>.IsAssignableFrom mc.Arguments.[1].Type then
            let join = typeof<string>.GetMethod("Join", [| typeof<string>; typeof<seq<string>> |])
            Some(Expression.Call(join, mc.Arguments.[0], Expression.Convert(mc.Arguments.[1], typeof<seq<string>>)) :> Expression)
        else
        // List and Array functions that give a value (List.length, List.max ks), not a list, are those of Seq: a list
        // the query writes out (`let ks = [ x.A; x.B ]`) is a list value of the row.
        let givesValue = not (typeof<System.Collections.IEnumerable>.IsAssignableFrom mc.Type) || mc.Type = typeof<string>
        // List.map and List.filter (and Array's) give the list of what LINQ's Select and Where give: `List.ofSeq` of it.
        let lists = isOf [ "ListModule"; "ArrayModule" ] && (mc.Method.Name = "Map" || mc.Method.Name = "Filter" || mc.Method.Name = "Choose")
        if not (isOf [ "SeqModule" ] || isOf [ "ListModule"; "ArrayModule" ] && (exists || givesValue || lists) || isString && exists) then
            None
        else
            // The inlined ones pass the operations of their type first.
            let name, args =
                match mc.Method.Name, List.ofSeq mc.Arguments with
                | ("Sum$W" | "Average$W"), args -> mc.Method.Name.Replace("$W", ""), [ List.last args ]
                | ("SumBy$W" | "AverageBy$W"), args -> mc.Method.Name.Replace("$W", ""), args |> List.skip (args.Length - 2)
                | other -> other
            let elementOf (source: Expression) =
                let sequence (t: Type) = t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<seq<_>>
                if sequence source.Type then Some source.Type
                else source.Type.GetInterfaces() |> Array.tryFind sequence
                |> Option.map (fun t -> t.GetGenericArguments().[0])
            let find name (typeArguments: Type list) (parameters: Type list) =
                linqMethods.[name]
                |> Array.tryPick (fun m ->
                    if m.GetParameters().Length <> parameters.Length || (if m.IsGenericMethod then m.GetGenericArguments().Length else 0) <> typeArguments.Length then
                        None
                    else
                        let m = if typeArguments.IsEmpty then m else m.MakeGenericMethod(Array.ofList typeArguments)
                        if [ for p in m.GetParameters() -> p.ParameterType ] = parameters then Some m else None)
            let call name typeArguments (arguments: Expression list) =
                find name typeArguments [ for a in arguments -> a.Type ] |> Option.map (fun m -> Expression.Call(m, arguments) :> Expression)
            match args with
            | [] -> None
            | _ ->
                // F#'s String functions read a null text as an empty one.
                let source = if isString then Expression.Coalesce(List.last args, Expression.Constant "") :> Expression else List.last args
                elementOf source
                |> Option.bind (fun element ->
                    let sequence = typedefof<seq<_>>.MakeGenericType element
                    let source = if source.Type = sequence then source else Expression.Convert(source, sequence) :> Expression
                    let lambda (f: LambdaExpression) =
                        Expression.Lambda(typedefof<Func<_, _>>.MakeGenericType(element, f.ReturnType), f.Body, f.Parameters) :> Expression
                    let (|RowFunction|_|) (e: Expression) =
                        match e with
                        | FunctionLambda f when f.Parameters.[0].Type = element -> Some f
                        | _ -> None
                    // Values F# and LINQ order alike: not floating ones, where NaN differs, nor options, whose None is
                    // the least to F# and passed over by LINQ.
                    let isFloating = NaNSemantics.isFloatingClrType
                    let isOrderedAlike (t: Type) =
                        Kaminari.Sazanami.Marshalling.ClrTypeHelper.IsScalarType t && not (isFloating t) && not (Kaminari.Sazanami.Marshalling.ClrTypeHelper.AcceptsNull t && t <> typeof<string>)
                    match name, args with
                    | "Filter", [ RowFunction f; _ ] -> call "Where" [ element ] [ source; lambda f ]
                    | "Map", [ RowFunction f; _ ] -> call "Select" [ element; f.ReturnType ] [ source; lambda f ]
                    // The values of the Somes a function gives: a None is null.
                    | "Choose", [ RowFunction f; _ ] when f.ReturnType.IsGenericType && f.ReturnType.GetGenericTypeDefinition() = typedefof<option<_>> ->
                        let chosen = f.ReturnType
                        let value = chosen.GetGenericArguments().[0]
                        let o = Expression.Parameter(chosen, "__chosen")
                        call "Select" [ element; chosen ] [ source; lambda f ]
                        |> Option.bind (fun options ->
                            let some = Expression.Lambda(typedefof<Func<_, _>>.MakeGenericType(chosen, typeof<bool>), Expression.NotEqual(o, Expression.Constant(null, chosen)), o)
                            call "Where" [ chosen ] [ options; some ])
                        |> Option.bind (fun somes ->
                            let ofSome = Expression.Lambda(typedefof<Func<_, _>>.MakeGenericType(chosen, value), Expression.Property(o, "Value"), o)
                            call "Select" [ chosen; value ] [ somes; ofSome ])
                    | "Exists", [ RowFunction f; _ ] -> call "Any" [ element ] [ source; lambda f ]
                    | "ForAll", [ RowFunction f; _ ] -> call "All" [ element ] [ source; lambda f ]
                    | "SumBy", [ RowFunction f; _ ] -> call "Sum" [ element ] [ source; lambda f ]
                    | "AverageBy", [ RowFunction f; _ ] -> call "Average" [ element ] [ source; lambda f ]
                    | "Length", [ _ ] -> call "Count" [ element ] [ source ]
                    | "IsEmpty", [ _ ] -> call "Any" [ element ] [ source ] |> Option.map (fun any -> Expression.Not any :> Expression)
                    // F# tells every NaN from another and compares arrays by their items: LINQ does neither.
                    | "Distinct", [ _ ] when Kaminari.Sazanami.Marshalling.ClrTypeHelper.IsScalarType element && not (isFloating element) -> call "Distinct" [ element ] [ source ]
                    | ("MaxBy" | "MinBy" as name), [ RowFunction f; _ ] when isOrderedAlike f.ReturnType && f.ReturnType <> typeof<string> ->
                        call name [ element; f.ReturnType ] [ source; lambda f ]
                    | ("Max" | "Min" as name), [ _ ] when isOrderedAlike element && element <> typeof<string> -> call name [ element ] [ source ]
                    | "SortBy", [ RowFunction f; _ ] when isOrderedAlike f.ReturnType -> call "OrderBy" [ element; f.ReturnType ] [ source; lambda f ]
                    | "SortByDescending", [ RowFunction f; _ ] when isOrderedAlike f.ReturnType -> call "OrderByDescending" [ element; f.ReturnType ] [ source; lambda f ]
                    | "Truncate", [ count; _ ] -> call "Take" [ element ] [ source; count ]
                    | "Reverse", [ _ ] -> call "Reverse" [ element ] [ source ]
                    | "Head", [ _ ] -> call "First" [ element ] [ source ]
                    | "Last", [ _ ] -> call "Last" [ element ] [ source ]
                    | "Sum", [ _ ] -> call "Sum" [] [ source ]
                    | "Average", [ _ ] -> call "Average" [] [ source ]
                    | _ -> None)
                |> Option.map (fun e ->
                    if lists then
                        let listed = e.Type.GetGenericArguments().[0]
                        Expression.Call(mc.Method.DeclaringType.GetMethod("OfSeq").MakeGenericMethod listed, e) :> Expression
                    else
                        e)
                |> Option.filter (fun e -> mc.Type.IsAssignableFrom e.Type)

    /// The method of Math or MathF of exactly these parameter types that gives a `result`.
    let private tryMathMethod (name: string) (parameters: Type list) (result: Type) : MethodInfo option =
        [ typeof<Math>; typeof<MathF> ]
        |> List.tryPick (fun t ->
            // GetMethod also takes an overload the arguments widen to (Round of a float as a double's).
            t.GetMethod(name, [| yield! parameters |])
            |> Option.ofObj
            |> Option.filter (fun m -> m.ReturnType = result && [ for p in m.GetParameters() -> p.ParameterType ] = parameters))

    /// F#'s `<` of strings, as a query's expression tree holds it.
    let private stringLessThan =
        typeof<int option>.Assembly.GetType("Microsoft.FSharp.Core.Operators").GetMethod("op_LessThan").MakeGenericMethod typeof<string>

    let private isInteger (t: Type) =
        match Type.GetTypeCode t with
        | TypeCode.SByte | TypeCode.Byte | TypeCode.Int16 | TypeCode.UInt16 | TypeCode.Int32 | TypeCode.UInt32 | TypeCode.Int64 | TypeCode.UInt64 -> not t.IsEnum
        | _ -> false

    /// `pown x n` of a floating x as the products FSharp.Core computes it by (repeated squaring), not as a power: Math.Pow
    /// can differ in the last bit. For a small constant exponent; None for another, and for an integer x, whose products
    /// are checked (see NumericTranslator.translateIntegerPower).
    let private tryExpandPower (x: Expression) (exponent: Expression) : Expression option =
        let rec power n : Expression =
            match n with
            | 1 -> x
            | _ ->
                let half = power (n / 2)
                let square = Expression.Multiply(half, half)
                if n % 2 = 0 then square else Expression.Multiply(square, x)
        if x.Type <> typeof<float> && x.Type <> typeof<float32> then
            None
        else
            match PartialEvaluator.tryEvaluate exponent with
            | Some(:? int as n) when n >= 1 && n <= NumericTranslator.maxExpandedExponent -> Some(power n)
            | _ -> None

    /// <summary>
    /// A call of an F# core function (<c>abs</c>, <c>max</c>, <c>**</c>, <c>string</c>, <c>defaultArg</c>,
    /// <c>Option.map</c>, ...) over reduced arguments, as the .NET expression of the same value that the translators
    /// know; any other call as it is. The compiler calls most numeric ones through the implementation for their type
    /// (<c>Abs$W(x => Abs(x), value)</c>).
    /// </summary>
    /// <summary>
    /// Whether an option that a condition chooses is a Some, when each of its branches is a None (null) or a Some, or
    /// another such condition: <c>IIF(c, None, Some v)</c> is <c>!c</c>.
    /// </summary>
    let private isOption (t: Type) = t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<int option>

    let rec private tryOptionCase (chosen: ConditionalExpression) : Expression option =
        let rec isSome (e: Expression) : Expression option =
            match e with
            | :? ConstantExpression as c when isNull c.Value -> Some(Expression.Constant false :> Expression)
            | :? MethodCallExpression as call when call.Method.Name = "Some" && isNull call.Object && isOption call.Method.DeclaringType ->
                Some(Expression.Constant true :> Expression)
            | :? ConditionalExpression as inner -> tryOptionCase inner
            | _ -> None
        match isSome chosen.IfTrue, isSome chosen.IfFalse with
        | Some(:? ConstantExpression as a), Some(:? ConstantExpression as b) when (a.Value :?> bool) <> (b.Value :?> bool) ->
            Some(if a.Value :?> bool then chosen.Test else Expression.Not chosen.Test :> Expression)
        | Some a, Some b -> Some(Expression.Condition(chosen.Test, a, b) :> Expression)
        | _ -> None

    let rec private asDotNetCall (mc: MethodCallExpression) : Expression =
        let args = List.ofSeq mc.Arguments
        let types = args |> List.map (fun a -> a.Type)
        let math name = tryMathMethod name types mc.Type |> Option.map (fun m -> Expression.Call(m, args) :> Expression)
        let condition test a b = Expression.Condition(test, a, b) :> Expression
        let rewritten =
            if not (isNull mc.Object) then
                None
            elif isCoreMethod "Operators" mc.Method then
                match mc.Method.Name, args with
                | "PowInteger$W", [ _; _; _; x; n ]
                | "PowInteger", [ x; n ] -> tryExpandPower x n
                | name, implementation :: values when name.EndsWith "$W" ->
                    let rec apply (f: Expression) values =
                        match f, values with
                        | body, [] -> Some body
                        | FunctionLambda f, value :: rest -> apply (applyLambda f value) rest
                        | _ -> None
                    match apply implementation values with
                    | Some(:? MethodCallExpression as call) when call.Type = mc.Type -> Some(asDotNetCall call)
                    | _ -> None
                // Of floats, NaN when either is, as compiled F# gives (its generic form, which an expression compiled in
                // memory calls, compares instead).
                | ("Max" | "Min" as name), [ a; b ] ->
                    math name
                    |> Option.orElseWith (fun () ->
                        // Dates and times: F#'s own definition.
                        if a.Type.IsValueType && not (isNull (a.Type.GetMethod("op_LessThan", [| a.Type; a.Type |]))) then
                            let less = Expression.LessThan(a, b)
                            Some(if name = "Max" then condition less b a else condition less a b)
                        // Strings, in the order of `<` on them (ordinal), null the least: a comparison with a null is null
                        // in the engine, so the nulls are told apart first.
                        elif a.Type = typeof<string> then
                            let isNull x = Expression.Equal(x, Expression.Constant(null, typeof<string>))
                            let less = Expression.LessThan(a, b, false, stringLessThan)
                            if name = "Max" then
                                Some(condition (isNull a) b (condition less b a))
                            else
                                let anyNull = Expression.OrElse(isNull a, isNull b)
                                Some(condition anyNull (Expression.Constant(null, typeof<string>)) (condition less a b))
                        else
                            None)
                | "op_Exponentiation", _ -> math "Pow"
                | ("Abs" | "Sign" | "Round" | "Floor" | "Ceiling" | "Truncate" | "Sqrt" | "Exp" | "Log" | "Log10" | "Sin" | "Cos"
                  | "Tan" | "Asin" | "Acos" | "Atan" | "Atan2" | "Sinh" | "Cosh" | "Tanh" as name),
                  _ -> math name
                | "Compare", [ a; b ] when isInteger a.Type ->
                    Some(condition (Expression.LessThan(a, b)) (Expression.Constant -1) (condition (Expression.GreaterThan(a, b)) (Expression.Constant 1) (Expression.Constant 0)))
                | "Identity", [ x ] -> Some x
                | "ToString", [ x ] when x.Type = typeof<bool> -> Some(condition x (Expression.Constant "True") (Expression.Constant "False"))
                | "ToString", [ x ] when x.Type = typeof<string> -> Some(Expression.Coalesce(x, Expression.Constant ""))
                | "ToString", [ x ] when x.Type.IsValueType && not x.Type.IsEnum && typeof<IFormattable>.IsAssignableFrom x.Type ->
                    x.Type.GetMethod("ToString", [| typeof<IFormatProvider> |])
                    |> Option.ofObj
                    |> Option.map (fun m -> Expression.Call(x, m, Expression.Constant(Globalization.CultureInfo.InvariantCulture, typeof<IFormatProvider>)))
                | "DefaultArg", [ option; value ] ->
                    let defaultValue = typeof<int option>.Assembly.GetType("Microsoft.FSharp.Core.OptionModule").GetMethod "DefaultValue"
                    Some(Expression.Call(defaultValue.MakeGenericMethod value.Type, value, option))
                | _ -> None
            elif (mc.Method.DeclaringType = typeof<float> || mc.Method.DeclaringType = typeof<float32>) && mc.Method.Name = "Pow" then
                math "Pow"
            elif isCoreMethod "OptionModule" mc.Method || isCoreMethod "ValueOption" mc.Method then
                // None is null; ValueNone is a value of its own.
                let isNone (option: Expression) =
                    if option.Type.IsValueType then Expression.Property(option, "IsNone") :> Expression
                    else Expression.Equal(option, Expression.Constant(null, option.Type))
                let valueOf (option: Expression) = Expression.Property(option, "Value") :> Expression
                let none (t: Type) = Expression.Constant((if t.IsValueType then Activator.CreateInstance t else null), t) :> Expression
                let some (t: Type) (value: Expression) =
                    Expression.Call(t.GetMethod(if t.IsValueType then "NewValueSome" else "Some"), value) :> Expression
                let ifSome (option: Expression) (present: Expression) (missing: Expression) = condition (isNone option) missing present
                match mc.Method.Name, args with
                | "Map", [ FunctionLambda f; option ] -> Some(ifSome option (some mc.Type (applyLambda f (valueOf option))) (none mc.Type))
                | "Bind", [ FunctionLambda f; option ] -> Some(ifSome option (applyLambda f (valueOf option)) (none mc.Type))
                | "Filter", [ FunctionLambda f; option ] -> Some(ifSome option (condition (applyLambda f (valueOf option)) option (none mc.Type)) (none mc.Type))
                | "Exists", [ FunctionLambda f; option ] -> Some(ifSome option (applyLambda f (valueOf option)) (Expression.Constant false))
                | "ForAll", [ FunctionLambda f; option ] -> Some(ifSome option (applyLambda f (valueOf option)) (Expression.Constant true))
                | "OrElse", [ ifNone; option ] -> Some(ifSome option option ifNone)
                // Of an object: one of two objects, which a condition chooses (the value of a scalar's is a column's own).
                | "DefaultValue", [ value; option ] when not (Kaminari.Sazanami.Marshalling.ClrTypeHelper.IsScalarType value.Type) ->
                    Some(ifSome option (valueOf option) value)
                | "ToNullable", [ option ] -> Some(ifSome option (Expression.Convert(valueOf option, mc.Type)) (Expression.Constant(null, mc.Type)))
                | "OfNullable", [ value ] -> Some(condition (Expression.Property(value, "HasValue")) (some mc.Type (Expression.Property(value, "Value"))) (none mc.Type))
                | "ToObj", [ option ] -> Some(ifSome option (valueOf option) (Expression.Constant(null, mc.Type)))
                | "OfObj", [ value ] ->
                    // `Option.ofObj (box k)` of a missing side tests k itself, as `isNull (box k)` does.
                    let tested =
                        match value with
                        | :? MethodCallExpression as boxed when boxed.Method.Name = "Box" && isCoreMethod "Operators" boxed.Method && not boxed.Arguments.[0].Type.IsValueType ->
                            boxed.Arguments.[0]
                        | _ -> value
                    Some(condition (Expression.Equal(tested, Expression.Constant(null, tested.Type))) (none mc.Type) (some mc.Type value))
                | ("IsSome" | "IsNone"), [ :? ConditionalExpression as chosen ] ->
                    tryOptionCase chosen |> Option.map (fun isSome -> if mc.Method.Name = "IsSome" then isSome else Expression.Not isSome :> Expression)
                | _ -> None
            // The case of an option one of two chooses (`match Option.ofObj (box k) with Some _ -> ..`): 1 for Some,
            // 0 for None, of whichever the condition takes, when each branch is a None or a Some.
            elif mc.Method.Name = "GetTag" && isOption mc.Method.DeclaringType then
                match args with
                | [ :? ConditionalExpression as chosen ] ->
                    tryOptionCase chosen |> Option.map (fun isSome -> condition isSome (Expression.Constant 1) (Expression.Constant 0))
                | _ -> None
            else
                tryAsLinqMethod mc
        rewritten |> Option.defaultValue (mc :> Expression)

    /// The lambda and the value of F#'s `value |> function`, when the function is one the query writes out (a lambda, or a
    /// function applied to all but its last argument).
    let private (|PipedInto|_|) (mc: MethodCallExpression) =
        if mc.Method.Name = "op_PipeRight" && isCoreMethod "Operators" mc.Method then
            match mc.Arguments.[1] with
            | FunctionLambda f -> Some(f, mc.Arguments.[0])
            | _ -> None
        else
            None

    /// <summary>
    /// F#'s comparison of two tuples (<c>(x.K, x.S) = (1, "a")</c>, <c>(x.K, x.S) &lt; (y.K, y.S)</c>) as one of their
    /// items, each by the same operator: all of them equal, or the first pair that differs in order.
    /// </summary>
    let rec private tryCompareItems (op: ExpressionType) (left: Expression) (right: Expression) (method: MethodInfo) : Expression option =
        let isTuple = Microsoft.FSharp.Reflection.FSharpType.IsTuple left.Type && left.Type = right.Type
        // A record compares as F# compares it: field by field, in their order.
        let isRecord = Microsoft.FSharp.Reflection.FSharpType.IsRecord left.Type && left.Type = right.Type && not left.Type.IsValueType
        if not (isTuple || isRecord) || isNull method || not method.IsGenericMethod || not (isCoreMethod "Operators" method) then
            None
        else
            let fields = if isRecord then Microsoft.FSharp.Reflection.FSharpType.GetRecordFields left.Type else [||]
            let types = if isRecord then fields |> Array.map _.PropertyType else Microsoft.FSharp.Reflection.FSharpType.GetTupleElements left.Type
            let items (tuple: Expression) : Expression list option =
                match tuple with
                | :? NewExpression as made when made.Arguments.Count = types.Length -> Some(List.ofSeq made.Arguments)
                | _ when types.Length > 7 && not isRecord -> None
                // A record that may be null (a missing side, a None) is not taken apart.
                | _ when readsRows tuple ->
                    Some [ for i in 1 .. types.Length -> memberNamed tuple (if isRecord then fields.[i - 1].Name else $"Item{i}") ]
                | _ ->
                    // A value the query was given; a function of the user's that makes it is called once, here.
                    let evaluated =
                        PartialEvaluator.tryEvaluate tuple
                        |> Option.orElseWith (fun () -> try Some(Expression.Lambda<Func<obj>>(Expression.Convert(tuple, typeof<obj>)).Compile().Invoke()) with _ -> None)
                    match evaluated with
                    | Some value when not (isNull value) ->
                        let values = if isRecord then Microsoft.FSharp.Reflection.FSharpValue.GetRecordFields value else Microsoft.FSharp.Reflection.FSharpValue.GetTupleFields value
                        Some [ for t, item in Array.zip types values -> Expression.Constant(item, t) ]
                    | _ -> None
            let compare (op: ExpressionType) (l: Expression) (r: Expression) : Expression =
                let name =
                    match op with
                    | ExpressionType.Equal -> "op_Equality"
                    | ExpressionType.LessThan -> "op_LessThan"
                    | ExpressionType.LessThanOrEqual -> "op_LessThanOrEqual"
                    | ExpressionType.GreaterThan -> "op_GreaterThan"
                    | _ -> "op_GreaterThanOrEqual"
                let ofItem = method.DeclaringType.GetMethod(name).MakeGenericMethod l.Type
                tryCompareItems op l r ofItem |> Option.defaultWith (fun () -> Expression.MakeBinary(op, l, r, false, ofItem))
            let equal (l, r) = compare ExpressionType.Equal l r
            let both a b = Expression.AndAlso(a, b) :> Expression
            // An F# record is never null as a value of its type (a missing side of a join is tested with `isNull (box k)`).
            let whenPresent (e: Expression) = e
            match items left, items right with
            | Some _, Some _ when isRecord && readsRows left && readsRows right -> None
            | Some ls, Some rs ->
                let pairs = List.zip ls rs
                match op with
                | ExpressionType.Equal -> Some(pairs |> List.map equal |> List.reduce both |> whenPresent)
                | ExpressionType.NotEqual -> Some(Expression.Not(pairs |> List.map equal |> List.reduce both |> whenPresent))
                | ExpressionType.LessThan | ExpressionType.LessThanOrEqual
                | ExpressionType.GreaterThan | ExpressionType.GreaterThanOrEqual ->
                    // Only the last items may be equal, for <= and >=.
                    let strict =
                        match op with
                        | ExpressionType.LessThan | ExpressionType.LessThanOrEqual -> ExpressionType.LessThan
                        | _ -> ExpressionType.GreaterThan
                    let rec from pairs : Expression =
                        match pairs with
                        | [ l, r ] -> compare op l r
                        | (l, r) :: rest -> Expression.OrElse(compare strict l r, both (compare ExpressionType.Equal l r) (from rest))
                        | [] -> Expression.Constant true
                    Some(from pairs)
                | _ -> None
            | _ -> None

    /// 1. Beta-reduction: reduce curried F# closure .Invoke(...), tuple operators, and structural expressions
    let rec betaReduce (expr: Expression) : Expression =
        match expr with
        | null -> null
        // A block binding values (F# 11's tuple patterns, see isLetBlock): its value, each variable replaced by the value
        // bound to it (a value may use the variables bound before it), as an invoked lambda is reduced.
        | :? BlockExpression as block when isLetBlock block ->
            let bound = Dictionary<ParameterExpression, Expression>(HashIdentity.Reference)
            for e in Seq.take (block.Expressions.Count - 1) block.Expressions do
                let assign = e :?> BinaryExpression
                bound.[assign.Left :?> ParameterExpression] <- ParameterReplacer(bound).Visit(betaReduce assign.Right)
            betaReduce (ParameterReplacer(bound).Visit block.Expressions.[block.Expressions.Count - 1])
        // F#'s None of an option: a null (not of a value option, whose ValueNone is a value).
        | :? MemberExpression as me when isNull me.Expression && me.Member.Name = "None" && me.Type.IsGenericType && me.Type.GetGenericTypeDefinition() = typedefof<option<_>> ->
            Expression.Constant(null, me.Type) :> Expression
        | :? MethodCallExpression as mc when isNull mc.Object && mc.Method.Name = "get_None" && mc.Arguments.Count = 0 && mc.Type.IsGenericType && mc.Type.GetGenericTypeDefinition() = typedefof<option<_>> ->
            Expression.Constant(null, mc.Type) :> Expression
        | :? MethodCallExpression as mc when mc.Method.Name = "Invoke" && not (isNull mc.Object) ->
            let reducedObj = betaReduce mc.Object
            let reducedArgs = mc.Arguments |> Seq.map betaReduce |> Seq.toList

            let rec unwrapLambda (e: Expression) : LambdaExpression option =
                match e with
                | null -> None
                | :? LambdaExpression as l -> Some l
                | :? UnaryExpression as u when u.NodeType = ExpressionType.Quote || u.NodeType = ExpressionType.Convert ->
                    unwrapLambda u.Operand
                | _ -> None

            match unwrapLambda reducedObj with
            | Some lambda when lambda.Parameters.Count = reducedArgs.Length ->
                let dict = Dictionary<ParameterExpression, Expression> HashIdentity.Reference

                List.zip (lambda.Parameters |> Seq.toList) reducedArgs
                |> List.iter (fun (p, arg) -> dict.[p] <- arg)

                let substituted = ParameterReplacer(dict).Visit lambda.Body
                betaReduce substituted
            | _ ->
                let newArgs = reducedArgs |> List.toArray

                if isNull mc.Object then
                    Expression.Call(mc.Method, newArgs) :> Expression
                else
                    Expression.Call(mc.Object, mc.Method, newArgs) :> Expression

        | :? InvocationExpression as inv ->
            let reducedTarget = betaReduce inv.Expression
            let reducedArgs = inv.Arguments |> Seq.map betaReduce |> Seq.toList

            match reducedTarget with
            | :? LambdaExpression as lambda when lambda.Parameters.Count = reducedArgs.Length ->
                let dict = Dictionary<ParameterExpression, Expression>(HashIdentity.Reference)

                List.zip (lambda.Parameters |> Seq.toList) reducedArgs
                |> List.iter (fun (p, arg) -> dict.[p] <- arg)

                let substituted = ParameterReplacer(dict).Visit lambda.Body
                betaReduce substituted
            | _ -> Expression.Invoke(reducedTarget, reducedArgs |> List.toArray) :> Expression

        | :? MethodCallExpression as PipedInto(f, value) ->
            let bound = Dictionary<ParameterExpression, Expression>(HashIdentity.Reference)
            bound.[f.Parameters.[0]] <- value
            betaReduce (ParameterReplacer(bound).Visit f.Body)

        // Normalization of Operators.Fst and Operators.Snd
        | :? MethodCallExpression as mc when
            not (isNull mc.Method.DeclaringType)
            && (mc.Method.DeclaringType.FullName = "Microsoft.FSharp.Core.Operators"
                || mc.Method.DeclaringType.Name = "Operators")
            && (mc.Method.Name = "Fst" || mc.Method.Name = "Snd")
            && mc.Arguments.Count = 1 ->

            let target = betaReduce mc.Arguments.[0]
            let propName = if mc.Method.Name = "Fst" then "Item1" else "Item2"
            memberNamed target propName :> Expression

        | :? MethodCallExpression as mc ->
            let newObj = if isNull mc.Object then null else betaReduce mc.Object
            let newArgs = mc.Arguments |> Seq.map betaReduce |> Seq.toArray

            match tryExpandReflected mc.Method [ if not (isNull newObj) then newObj
                                                 yield! newArgs ] with
            | Some body -> betaReduce body
            | None ->
            asDotNetCall (if isNull newObj then Expression.Call(mc.Method, newArgs) else Expression.Call(newObj, mc.Method, newArgs))

        | :? LambdaExpression as l ->
            let newBody = betaReduce l.Body
            Expression.Lambda(l.Type, newBody, l.Parameters) :> Expression

        | :? UnaryExpression as u ->
            let newOp = betaReduce u.Operand

            if newOp = u.Operand then
                u :> Expression
            else
                Expression.MakeUnary(u.NodeType, newOp, u.Type, u.Method) :> Expression

        | :? BinaryExpression as b ->
            let newLeft = betaReduce b.Left
            let newRight = betaReduce b.Right

            match tryCompareItems b.NodeType newLeft newRight b.Method with
            | Some items -> items
            | None when newLeft = b.Left && newRight = b.Right -> b :> Expression
            | None -> Expression.MakeBinary(b.NodeType, newLeft, newRight, b.IsLiftedToNull, b.Method) :> Expression

        | :? ConditionalExpression as cond ->
            let newTest = betaReduce cond.Test
            let newIfTrue = betaReduce cond.IfTrue
            let newIfFalse = betaReduce cond.IfFalse
            if newTest = cond.Test && newIfTrue = cond.IfTrue && newIfFalse = cond.IfFalse then
                cond :> Expression
            else
                Expression.Condition(newTest, newIfTrue, newIfFalse) :> Expression

        | :? MemberExpression as me ->
            let newTarget = if isNull me.Expression then null else betaReduce me.Expression
            let expanded =
                match me.Member with
                | :? PropertyInfo as p when not (isNull newTarget) && p.CanRead -> tryExpandReflected p.GetMethod [ newTarget ]
                | _ -> None
            // The members of an F# list as LINQ's of a sequence.
            let ofList =
                if isNull newTarget || not newTarget.Type.IsGenericType || newTarget.Type.GetGenericTypeDefinition() <> typedefof<list<_>> then
                    None
                else
                    let element = newTarget.Type.GetGenericArguments().[0]
                    let call name = Expression.Call(typeof<Enumerable>, name, [| element |], newTarget) :> Expression
                    match me.Member.Name with
                    | "Length" -> Some(call "Count")
                    | "IsEmpty" -> Some(Expression.Not(call "Any") :> Expression)
                    | "Head" -> Some(call "First")
                    | _ -> None
            if expanded.IsSome then betaReduce expanded.Value
            elif ofList.IsSome then ofList.Value
            elif newTarget = me.Expression then me :> Expression
            else Expression.MakeMemberAccess(newTarget, me.Member) :> Expression

        | :? NewExpression as ne ->
            let newArgs = ne.Arguments |> Seq.map betaReduce |> Seq.toList
            let changed = Seq.zip ne.Arguments newArgs |> Seq.exists (fun (oldA, newA) -> oldA <> newA)
            match anonymousRecordMembers ne with
            | Some members -> Expression.New(ne.Constructor, newArgs, members) :> Expression
            | None when not changed -> ne :> Expression
            | None when isNull ne.Members || ne.Members.Count = 0 ->
                Expression.New(ne.Constructor, newArgs) :> Expression
            | None -> Expression.New(ne.Constructor, newArgs, ne.Members) :> Expression

        | :? MemberInitExpression as mie ->
            let newNew = betaReduce mie.NewExpression :?> NewExpression
            let newBindings =
                mie.Bindings
                |> Seq.map (fun b ->
                    match b with
                    | :? MemberAssignment as ma ->
                        let newExpr = betaReduce ma.Expression
                        if newExpr = ma.Expression then ma :> MemberBinding
                        else Expression.Bind(ma.Member, newExpr) :> MemberBinding
                    | other -> other)
                |> Seq.toList
            Expression.MemberInit(newNew, newBindings) :> Expression

        | :? NewArrayExpression as nae when nae.NodeType = ExpressionType.NewArrayInit ->
            let newElems = nae.Expressions |> Seq.map betaReduce |> Seq.toList
            let changed = Seq.zip nae.Expressions newElems |> Seq.exists (fun (oldA, newA) -> oldA <> newA)
            if not changed then nae :> Expression
            else Expression.NewArrayInit(nae.Type.GetElementType(), newElems) :> Expression

        | :? TypeBinaryExpression as tbe ->
            let newExpr = betaReduce tbe.Expression
            if newExpr = tbe.Expression then tbe :> Expression
            else Expression.TypeIs(newExpr, tbe.TypeOperand) :> Expression

        | other -> other

    /// Helper checking whether a lambda is an identity projection copying properties of an anonymous object or tuple
    let private isIdentityProjection (lambda: LambdaExpression) : bool =
        if lambda.Parameters.Count <> 1 then
            false
        else
            let param = lambda.Parameters.[0]
            let unwrapped = unwrapQuote lambda.Body

            let rec isIdentityMember (p: ParameterExpression) (expectedMember: string) (expr: Expression) =
                match unwrapQuote expr with
                | :? MemberExpression as me ->
                    match unwrapQuote me.Expression with
                    | :? ParameterExpression as pe ->
                        pe = p
                        && (me.Member.Name = expectedMember
                            || expectedMember = "Rest" && me.Member.Name = "Item8"
                            || expectedMember = "Item8" && me.Member.Name = "Rest")
                    | _ -> false
                | :? NewExpression as innerNe when isTupleOrAnon innerNe.Type ->
                    let innerMap = extractMemberMap innerNe
                    innerMap
                    |> Map.forall (fun innerMember innerArg ->
                        match unwrapQuote innerArg with
                        | :? MemberExpression as me ->
                            match unwrapQuote me.Expression with
                            | :? MemberExpression as parentMe ->
                                match unwrapQuote parentMe.Expression with
                                | :? ParameterExpression as pe ->
                                    pe = p
                                    && (parentMe.Member.Name = expectedMember
                                        || expectedMember = "Rest" && parentMe.Member.Name = "Item8"
                                        || expectedMember = "Item8" && parentMe.Member.Name = "Rest")
                                    && me.Member.Name = innerMember
                                | _ -> false
                            | _ -> false
                        | _ -> false)
                | _ -> false

            match unwrapped with
            | :? ParameterExpression as p when p = param -> true
            | :? MemberInitExpression as mie when isTupleOrAnon mie.Type && mie.Type = param.Type ->
                mie.Bindings.Count > 0
                && mie.Bindings
                   |> Seq.forall (function
                       | :? MemberAssignment as ma -> isIdentityMember param ma.Member.Name ma.Expression
                       | _ -> false)
            | :? NewExpression as ne when isTupleOrAnon ne.Type && ne.Type = param.Type && ne.Arguments.Count > 0 ->
                let memberMap = extractMemberMap ne
                memberMap
                |> Map.forall (fun memberName argExpr -> isIdentityMember param memberName argExpr)
            | _ -> false

    let private isFSharpOperator (m: MethodInfo) (name: string) =
        m.Name = name && not (isNull m.DeclaringType) && m.DeclaringType.FullName = "Microsoft.FSharp.Core.Operators"

    /// F# `isNull x` and `isNull (box x)` over a reference or Nullable value, rewritten as the `x == null`
    /// comparison the translators understand (including for a whole joined record).
    let private tryRewriteIsNull (mc: MethodCallExpression) : Expression option =
        if isFSharpOperator mc.Method "IsNull" && mc.Arguments.Count = 1 then
            let target =
                match mc.Arguments.[0] with
                | :? MethodCallExpression as inner when isFSharpOperator inner.Method "Box" && inner.Arguments.Count = 1 ->
                    inner.Arguments.[0]
                | other -> other

            if not target.Type.IsValueType || not (isNull (Nullable.GetUnderlyingType target.Type)) then
                Some(Expression.Equal(target, Expression.Constant(null, target.Type)))
            else
                None
        else
            None

    /// The F# collection modules whose `contains value source` is a membership test.
    let private fsharpContainsModules =
        set [
            "Microsoft.FSharp.Collections.SeqModule"
            "Microsoft.FSharp.Collections.ListModule"
            "Microsoft.FSharp.Collections.ArrayModule"
            "Microsoft.FSharp.Collections.SetModule"
        ]

    let private isFSharpContains (m: MethodInfo) =
        m.Name = "Contains"
        && not (isNull m.DeclaringType)
        && fsharpContainsModules.Contains m.DeclaringType.FullName

    /// F# `Seq.contains x source` (and List/Array/Set.contains) takes the value first. Rewritten as
    /// `Enumerable.Contains(source, x)`, the shape that is translated as an IN filter over a local collection or
    /// grafted as a semi join over a subquery.
    let private tryRewriteCollectionContains (mc: MethodCallExpression) : Expression option =
        if isFSharpContains mc.Method && mc.Arguments.Count = 2 then
            let value = mc.Arguments.[0]
            let source = mc.Arguments.[1]
            let elementType = value.Type
            let sequenceType = typedefof<seq<_>>.MakeGenericType elementType
            if sequenceType.IsAssignableFrom source.Type then
                let contains =
                    typeof<Enumerable>.GetMethods()
                    |> Array.find (fun m -> m.Name = "Contains" && m.GetParameters().Length = 2)
                Some(Expression.Call(contains.MakeGenericMethod elementType, Expression.Convert(source, sequenceType), value) :> Expression)
            else
                None
        else
            None

    // ---------------------------------------------------------------------------------------------
    // Un-nesting a correlated SelectMany
    // ---------------------------------------------------------------------------------------------

    let private isSequenceOperator (m: MethodInfo) =
        m.DeclaringType = typeof<Queryable> || m.DeclaringType = typeof<Enumerable>

    /// Operators that act on each element independently, so applying them to the concatenation of the
    /// per-outer-row sequences equals concatenating their per-row results. DefaultIfEmpty, paging,
    /// ordering and set operators depend on the whole per-row sequence and must stay inside it.
    let private isElementWise (m: MethodInfo) =
        // The index-taking overloads (Func<TSource, int, ...>) number elements per sequence.
        let takesIndex () =
            m.GetGenericMethodDefinition().GetParameters()
            |> Array.exists (fun p ->
                let t = p.ParameterType
                // Queryable's overloads take the function as an expression.
                let t = if t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<Expression<_>> then t.GetGenericArguments().[0] else t
                t.IsGenericType && (t.GetGenericArguments() |> Array.tryItem 1) = Some typeof<int>)

        match m.Name with
        | "Select" | "Where" | "SelectMany" | "Join" | "GroupJoin" -> not (takesIndex ())
        | _ -> false

    let private funcShape (t: Type) =
        let t =
            if t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<Expression<_>> then t.GetGenericArguments().[0] else t
        if t.IsGenericType then t.GetGenericTypeDefinition().FullName else t.Name

    /// The Queryable counterpart of an Enumerable (or Queryable) operator, instantiated with `typeArgs`.
    let toQueryableMethod (m: MethodInfo) (typeArgs: Type[]) : MethodInfo option =
        let defParams = m.GetGenericMethodDefinition().GetParameters()

        typeof<Queryable>.GetMethods(BindingFlags.Public ||| BindingFlags.Static)
        |> Array.tryFind (fun q ->
            q.Name = m.Name
            && q.IsGenericMethodDefinition
            && q.GetGenericArguments().Length = typeArgs.Length
            && q.GetParameters().Length = defParams.Length
            && Array.forall2
                (fun (qp: ParameterInfo) (ep: ParameterInfo) -> qp.Position = 0 || funcShape qp.ParameterType = funcShape ep.ParameterType)
                (q.GetParameters())
                defParams)
        |> Option.map (fun q -> q.MakeGenericMethod typeArgs)

    let referencesParameter (p: ParameterExpression) (e: Expression) =
        let mutable found = false
        { new ExpressionVisitor() with
            override _.VisitParameter(node) =
                if node = p then found <- true
                node
        }.Visit e
        |> ignore
        found

    /// F# nests a `for` that follows another one (a second leftOuterJoin, a join after a leftOuterJoin) inside
    /// the first one's SelectMany, as a sequence over the outer row `a`:
    ///   src.SelectMany(a => C(a).op1(..a..).op2(..), (a, x) => x)
    /// Element-wise operators distribute over SelectMany, so this is rewritten as the flat chain
    ///   src.SelectMany(a => C(a), (a, d) => new AnonymousObject(a, d)).op1'(..).op2(..)
    /// where op1' reads its element `d` and the outer row `a` from the pair. C(a) keeps the operators that
    /// depend on a's whole sequence (DefaultIfEmpty). A result selector that reads only the inner element `x`
    /// becomes a trailing Select. The rewrite is skipped when a later operator, or the result selector, still
    /// reads `a`.
    let private tryUnnestSelectMany (mc: MethodCallExpression) : Expression option =
        if mc.Method.DeclaringType <> typeof<Queryable> || mc.Method.Name <> "SelectMany" || mc.Arguments.Count <> 3 then
            None
        else
            match unwrapQuote mc.Arguments.[1], unwrapQuote mc.Arguments.[2] with
            | (:? LambdaExpression as collSel), (:? LambdaExpression as resSel) when
                collSel.Parameters.Count = 1
                && resSel.Parameters.Count = 2
                && not (referencesParameter resSel.Parameters.[0] resSel.Body)
                ->
                let a = collSel.Parameters.[0]

                // Element-wise operators on top of the per-row sequence, outermost first.
                let rec liftable (e: Expression) acc =
                    match e with
                    | :? MethodCallExpression as call when
                        isNull call.Object && isSequenceOperator call.Method && call.Method.IsGenericMethod && isElementWise call.Method
                        ->
                        liftable call.Arguments.[0] (call :: acc)
                    | inner -> inner, acc

                let perRow, ops = liftable collSel.Body []

                match ops with
                | [] -> None
                // Filters keep the pairs, which the operator after them still reads.
                | first :: _ when
                    ops
                    |> List.skipWhile (fun op -> op.Method.Name = "Where")
                    |> function [] -> true | _ :: rest -> rest |> List.forall (fun op -> op.Arguments |> Seq.skip 1 |> Seq.forall (fun arg -> not (referencesParameter a arg)))
                    ->
                    let filters = ops |> List.takeWhile (fun op -> op.Method.Name = "Where")
                    let turning = ops |> List.skip filters.Length |> List.tryHead
                    let rest = ops |> List.skip (filters.Length + Option.count turning)
                    let elemType = (first.Method.GetGenericArguments()).[0]
                    let pairDef = typedefof<Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject<_, _>>
                    let pairType = pairDef.MakeGenericType(a.Type, elemType)
                    let item1 = pairType.GetProperty "Item1"
                    let item2 = pairType.GetProperty "Item2"
                    let d = Expression.Parameter(elemType, "d")
                    let pairCtor = pairType.GetConstructor [| a.Type; elemType |]
                    let pairSel =
                        Expression.Lambda(
                            Expression.New(pairCtor, [| a :> Expression; d :> Expression |], [| item1 :> MemberInfo; item2 :> MemberInfo |]),
                            [| a; d |])

                    // A query of its own is an IQueryable: the operator takes any sequence.
                    let collection = Expression.Lambda(typedefof<Func<_, _>>.MakeGenericType(a.Type, typedefof<IEnumerable<_>>.MakeGenericType elemType), perRow, a)
                    let flatSource =
                        toQueryableMethod mc.Method [| a.Type; elemType; pairType |]
                        |> Option.map (fun m ->
                            Expression.Call(m, mc.Arguments.[0], Expression.Quote collection, Expression.Quote pairSel)
                            :> Expression)

                    // Rebuilds `op` as a Queryable call over `source`, whose elements are `sourceElem`.
                    let rebuild (op: MethodCallExpression) (source: Expression) (sourceElem: Type) (rewriteLambda: int -> LambdaExpression -> LambdaExpression) =
                        let typeArgs = op.Method.GetGenericArguments() |> Array.copy
                        typeArgs.[0] <- sourceElem
                        toQueryableMethod op.Method typeArgs
                        |> Option.map (fun m ->
                            let args =
                                op.Arguments
                                |> Seq.mapi (fun i arg ->
                                    if i = 0 then source
                                    else
                                        match unwrapQuote arg with
                                        | :? LambdaExpression as l ->
                                            let l = rewriteLambda i l
                                            // Of the operator's own type (a SelectMany's sequence may be an IQueryable).
                                            let declared = m.GetParameters().[i].ParameterType.GetGenericArguments().[0]
                                            Expression.Quote(Expression.Lambda(declared, l.Body, l.Parameters)) :> Expression
                                        | other -> other)
                                |> Seq.toArray
                            Expression.Call(m, args) :> Expression)

                    // In the filters and the operator after them, the lambdas over the element (all but a join's inner key)
                    // take the pair instead: the element is pair.Item2 and the outer row pair.Item1.
                    let isJoin = turning |> Option.exists (fun op -> op.Method.Name = "Join" || op.Method.Name = "GroupJoin")
                    let p = Expression.Parameter(pairType, "pair")
                    let overPair (i: int) (l: LambdaExpression) =
                        if i = 3 then
                            l
                        else
                            let map = Dictionary<ParameterExpression, Expression>(HashIdentity.Reference)
                            map.[l.Parameters.[0]] <- Expression.Property(p, item2)
                            map.[a] <- Expression.Property(p, item1)
                            let body = ParameterReplacer(map).Visit l.Body
                            Expression.Lambda(body, Seq.append [ p ] (Seq.skip 1 l.Parameters))

                    let joinInnerKeyReadsRow =
                        isJoin && (match unwrapQuote turning.Value.Arguments.[3] with :? LambdaExpression as l -> referencesParameter a l | _ -> false)

                    if joinInnerKeyReadsRow then
                        None
                    else
                        let elementOf (src: Expression) = (src.Type.GetGenericArguments()).[0]

                        // A result selector reading only the inner element becomes a trailing Select.
                        let applyResultSelector (chain: Expression) =
                            let x = resSel.Parameters.[1]
                            if obj.ReferenceEquals(resSel.Body, x) && turning.IsSome then
                                Some chain
                            else
                                let selectDef =
                                    typeof<Queryable>.GetMethods()
                                    |> Array.find (fun m ->
                                        m.Name = "Select"
                                        && (m.GetParameters().[1].ParameterType.GetGenericArguments().[0]).GetGenericTypeDefinition() = typedefof<Func<_, _>>)
                                let select = selectDef.MakeGenericMethod(elementOf chain, resSel.ReturnType)
                                let result =
                                    if turning.IsSome then
                                        Expression.Lambda(resSel.Body, x)
                                    else
                                        let ofPair = Dictionary<ParameterExpression, Expression>(HashIdentity.Reference)
                                        ofPair.[x] <- Expression.Property(p, item2)
                                        Expression.Lambda(ParameterReplacer(ofPair).Visit resSel.Body, p)
                                Some(Expression.Call(select, chain, Expression.Quote result) :> Expression)

                        let overPairs = filters @ Option.toList turning
                        let chained elementType rewriteLambda acc op = acc |> Option.bind (fun (src: Expression) -> rebuild op src (elementType src) rewriteLambda)
                        rest
                        |> List.fold (chained elementOf (fun _ l -> l)) (overPairs |> List.fold (chained (fun _ -> pairType) overPair) flatSource)
                        |> Option.bind applyResultSelector
                | _ -> None
            | _ -> None

    /// The Where / Select operators (not the index-taking ones) on top of a SelectMany's per-row sequence, outermost
    /// last, and the sequence under them.
    let private filtersAndProjections (body: Expression) =
        let rec peel (e: Expression) acc =
            match e with
            | :? MethodCallExpression as call when
                isNull call.Object && isSequenceOperator call.Method && call.Method.IsGenericMethod
                && (call.Method.Name = "Where" || call.Method.Name = "Select") && isElementWise call.Method
                ->
                peel call.Arguments.[0] (call :: acc)
            | inner -> inner, acc
        peel body []

    /// <summary>
    /// A SelectMany over an independent sequence filtered and projected by the outer row (a correlated subquery, as C#
    /// writes a lateral join):
    ///   src.SelectMany(a => S.Where(y => P(a, y)).Select(y => f(a, y)), (a, z) => r(a, z))
    /// where S, with the filters and projections before the first that reads `a`, does not read it. Filters and projections distribute over SelectMany, so it is the flat chain
    ///   src.SelectMany(a => S, (a, d) => new AnonymousObject(a, d)).Where(p => P(p.Item1, p.Item2))
    ///      .Select(p => new AnonymousObject(p.Item1, f(p.Item1, p.Item2))).Select(p => r(p.Item1, p.Item2))
    /// an uncorrelated cross join and filters over the pair, which joins become; without a result selector the last
    /// Select takes the element. Unlike tryUnnestSelectMany, every operator and the result selector may read `a`.
    /// Language-neutral: the stage parser applies it to every query (C# writes this shape directly).
    /// </summary>
    let tryUnnestCorrelatedSelectMany (mc: MethodCallExpression) : Expression option =
        if mc.Method.DeclaringType <> typeof<Queryable> || mc.Method.Name <> "SelectMany" || (mc.Arguments.Count <> 2 && mc.Arguments.Count <> 3) then
            None
        else
            let resSel =
                if mc.Arguments.Count = 3 then
                    match unwrapQuote mc.Arguments.[2] with
                    | :? LambdaExpression as l when l.Parameters.Count = 2 -> Some(Some l)
                    | _ -> None
                else Some None
            match unwrapQuote mc.Arguments.[1], resSel with
            | (:? LambdaExpression as collSel), Some resSel when collSel.Parameters.Count = 1 ->
                let a = collSel.Parameters.[0]
                let root, ops = filtersAndProjections collSel.Body
                // The steps before the first that reads the outer row are the sequence's own.
                let own, ops = (ops |> List.takeWhile (referencesParameter a >> not)), (ops |> List.skipWhile (referencesParameter a >> not))
                let perRow = match List.tryLast own with Some last -> last :> Expression | None -> root
                let elementOf (t: Type) =
                    t.GetInterfaces() |> Seq.append [ t ]
                    |> Seq.tryPick (fun i -> if i.IsGenericType && i.GetGenericTypeDefinition() = typedefof<IEnumerable<_>> then Some(i.GetGenericArguments().[0]) else None)
                match elementOf perRow.Type with
                // Groups are no values to pair with a row: their projections stay beside the grouping (a lateral join).
                | Some elemType when elemType.IsGenericType && elemType.GetGenericTypeDefinition() = typedefof<System.Linq.IGrouping<_, _>> -> None
                | Some elemType when not ops.IsEmpty && not (referencesParameter a perRow) ->
                    let pairDef = typedefof<Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject<_, _>>
                    let pairOf (item2: Type) = pairDef.MakeGenericType(a.Type, item2)
                    let newPair (pairType: Type) (item1: Expression) (item2: Expression) =
                        Expression.New(pairType.GetConstructor [| a.Type; item2.Type |], [| item1; item2 |],
                            [| pairType.GetProperty "Item1" :> MemberInfo; pairType.GetProperty "Item2" |]) :> Expression
                    // The overload of `arity` parameters whose first lambda is a Func of two type arguments (not the
                    // index-taking one).
                    let queryable name (arity: int) =
                        typeof<Queryable>.GetMethods(BindingFlags.Public ||| BindingFlags.Static)
                        |> Array.find (fun m ->
                            m.Name = name && m.GetParameters().Length = arity
                            && (let f = m.GetParameters().[1].ParameterType.GetGenericArguments().[0] in f.GetGenericArguments().Length = 2))
                    // The per-row lambda's body read over the pair: its element is pair.Item2, the outer row pair.Item1.
                    let overPair (pair: ParameterExpression) (element: ParameterExpression) (body: Expression) =
                        let map = Dictionary<ParameterExpression, Expression>(HashIdentity.Reference)
                        map.[element] <- Expression.Property(pair, "Item2")
                        map.[a] <- Expression.Property(pair, "Item1")
                        ParameterReplacer(map).Visit body
                    let firstPair = pairOf elemType
                    let d = Expression.Parameter(elemType, "d")
                    let collection = Expression.Lambda(typedefof<Func<_, _>>.MakeGenericType(a.Type, typedefof<IEnumerable<_>>.MakeGenericType elemType), perRow, [| a |])
                    let flat =
                        Expression.Call(
                            (queryable "SelectMany" 3).MakeGenericMethod(a.Type, elemType, firstPair), mc.Arguments.[0],
                            Expression.Quote collection, Expression.Quote(Expression.Lambda(newPair firstPair a d, [| a; d |]))) :> Expression
                    let chain, pairType =
                        ops
                        |> List.fold
                            (fun (source: Expression, pairType: Type) (op: MethodCallExpression) ->
                                let lambda = unwrapQuote op.Arguments.[1] :?> LambdaExpression
                                let pair = Expression.Parameter(pairType, "pair")
                                let body = overPair pair lambda.Parameters.[0] lambda.Body
                                if op.Method.Name = "Where" then
                                    Expression.Call((queryable "Where" 2).MakeGenericMethod pairType, source, Expression.Quote(Expression.Lambda(body, [| pair |]))) :> Expression,
                                    pairType
                                else
                                    let next = pairOf body.Type
                                    let item1 = Expression.Property(pair, "Item1") :> Expression
                                    Expression.Call((queryable "Select" 2).MakeGenericMethod(pairType, next), source,
                                        Expression.Quote(Expression.Lambda(newPair next item1 body, [| pair |]))) :> Expression,
                                    next)
                            (flat, firstPair)
                    let pair = Expression.Parameter(pairType, "pair")
                    let result =
                        match resSel with
                        | Some r ->
                            let map = Dictionary<ParameterExpression, Expression>(HashIdentity.Reference)
                            map.[r.Parameters.[0]] <- Expression.Property(pair, "Item1")
                            map.[r.Parameters.[1]] <- Expression.Property(pair, "Item2")
                            ParameterReplacer(map).Visit r.Body
                        | None -> Expression.Property(pair, "Item2") :> Expression
                    Some(Expression.Call((queryable "Select" 2).MakeGenericMethod(pairType, result.Type), chain, Expression.Quote(Expression.Lambda(result, [| pair |]))) :> Expression)
                | _ -> None
            | _ -> None

    /// <summary>
    /// A SelectMany over an independent sequence filtered by the outer row and defaulted when empty (C#'s lateral
    /// left join):
    ///   src.SelectMany(a => S.Where(y => fa1(a) == fy1(y) &amp;&amp; … &amp;&amp; Q(y)).DefaultIfEmpty(), (a, z) => r(a, z))
    /// is the left join
    ///   src.GroupJoin(S.Where(y => Q(y)), a => key(fa…), y => key(fy…), (a, g) => new AnonymousObject(a, g))
    ///      .SelectMany(p => p.Item2.DefaultIfEmpty(), (p, z) => r(p.Item1, z))
    /// when every conjunct of the filter is an equality of a part reading only `a` with a part reading only `y`, or
    /// reads only `y`. Keys must be non-nullable value types: `==` on nulls is true where join keys never match.
    /// </summary>
    let tryCorrelatedLeftJoin (mc: MethodCallExpression) : Expression option =
        if mc.Method.DeclaringType <> typeof<Queryable> || mc.Method.Name <> "SelectMany" || (mc.Arguments.Count <> 2 && mc.Arguments.Count <> 3) then
            None
        else
            let resSel =
                if mc.Arguments.Count = 3 then
                    match unwrapQuote mc.Arguments.[2] with
                    | :? LambdaExpression as l when l.Parameters.Count = 2 -> Some(Some l)
                    | _ -> None
                else Some None
            match unwrapQuote mc.Arguments.[1], resSel with
            | (:? LambdaExpression as collSel), Some resSel when collSel.Parameters.Count = 1 ->
                let a = collSel.Parameters.[0]
                match collSel.Body with
                | :? MethodCallExpression as dflt when
                    isNull dflt.Object && isSequenceOperator dflt.Method && dflt.Method.Name = "DefaultIfEmpty" && dflt.Arguments.Count = 1
                    ->
                    // The Where filters under DefaultIfEmpty, and the independent sequence under them.
                    let rec wheres (e: Expression) acc =
                        match e with
                        | :? MethodCallExpression as w when
                            isNull w.Object && isSequenceOperator w.Method && w.Method.Name = "Where" && isElementWise w.Method
                            ->
                            wheres w.Arguments.[0] ((unwrapQuote w.Arguments.[1] :?> LambdaExpression) :: acc)
                        | inner -> inner, acc
                    let source, filters = wheres dflt.Arguments.[0] []
                    let elemType = dflt.Method.GetGenericArguments().[0]
                    let y = Expression.Parameter(elemType, "y")
                    let rec conjuncts (e: Expression) =
                        match e with
                        | :? BinaryExpression as b when b.NodeType = ExpressionType.AndAlso -> conjuncts b.Left @ conjuncts b.Right
                        | e -> [ e ]
                    let parts =
                        filters
                        |> List.collect (fun l ->
                            let map = Dictionary<ParameterExpression, Expression>(HashIdentity.Reference)
                            map.[l.Parameters.[0]] <- y
                            conjuncts (ParameterReplacer(map).Visit l.Body))
                    let reads (p: ParameterExpression) e = referencesParameter p e
                    let isKeyType (t: Type) = t.IsValueType && isNull (Nullable.GetUnderlyingType t)
                    // Each conjunct as a key pair (outer part, inner part), or an inner-only filter; None otherwise.
                    let classified =
                        parts
                        |> List.map (fun part ->
                            match part with
                            | _ when not (reads a part) -> Some(Choice2Of2 part)
                            | :? BinaryExpression as eq when eq.NodeType = ExpressionType.Equal && isNull eq.Method && isKeyType eq.Left.Type ->
                                match reads a eq.Left, reads y eq.Left, reads a eq.Right, reads y eq.Right with
                                | true, false, false, true -> Some(Choice1Of2(eq.Left, eq.Right))
                                | false, true, true, false -> Some(Choice1Of2(eq.Right, eq.Left))
                                | _ -> None
                            | _ -> None)
                    let keys = classified |> List.choose (function Some(Choice1Of2 k) -> Some k | _ -> None)
                    let innerOnly = classified |> List.choose (function Some(Choice2Of2 f) -> Some f | _ -> None)
                    if referencesParameter a source || keys.IsEmpty || keys.Length > 7 || classified |> List.exists Option.isNone then
                        None
                    else
                        let isQueryableSource = typedefof<IQueryable<_>>.MakeGenericType(elemType).IsAssignableFrom source.Type
                        let inner =
                            match innerOnly with
                            | [] -> source
                            | first :: rest ->
                                let body = rest |> List.fold (fun acc f -> Expression.AndAlso(acc, f) :> Expression) first
                                let lambda = Expression.Lambda(body, [| y |])
                                if isQueryableSource then
                                    let where = typeof<Queryable>.GetMethods() |> Array.find (fun m -> m.Name = "Where" && (m.GetParameters().[1].ParameterType.GetGenericArguments().[0]).GetGenericArguments().Length = 2)
                                    Expression.Call(where.MakeGenericMethod elemType, source, Expression.Quote lambda) :> Expression
                                else
                                    let where = typeof<Enumerable>.GetMethods() |> Array.find (fun m -> m.Name = "Where" && m.GetParameters().[1].ParameterType.GetGenericArguments().Length = 2)
                                    Expression.Call(where.MakeGenericMethod elemType, source, lambda) :> Expression
                        // One key: the value itself; several: an AnonymousObject of them, on both sides.
                        let key (part: (Expression * Expression) -> Expression) =
                            match keys with
                            | [ k ] -> part k
                            | _ ->
                                let values = keys |> List.map part
                                let keyType =
                                    Type.GetType($"Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject`{values.Length}, FSharp.Core")
                                        .MakeGenericType([| for v in values -> v.Type |])
                                Expression.New(keyType.GetConstructor [| for v in values -> v.Type |], values,
                                    [| for i in 1 .. values.Length -> keyType.GetProperty($"Item{i}") :> MemberInfo |]) :> Expression
                        let outerKey = Expression.Lambda(key fst, [| a |])
                        let innerKey = Expression.Lambda(key snd, [| y |]) // an Equal's operands share their type
                        let groupType = typedefof<IEnumerable<_>>.MakeGenericType elemType
                        let pairType = typedefof<Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject<_, _>>.MakeGenericType(a.Type, groupType)
                        let g = Expression.Parameter(groupType, "g")
                        let pairSel =
                            Expression.Lambda(
                                Expression.New(pairType.GetConstructor [| a.Type; groupType |], [| a :> Expression; g |],
                                    [| pairType.GetProperty "Item1" :> MemberInfo; pairType.GetProperty "Item2" |]),
                                [| a; g |])
                        let groupJoin =
                            typeof<Queryable>.GetMethods() |> Array.find (fun m -> m.Name = "GroupJoin" && m.GetParameters().Length = 5 && m.GetGenericArguments().Length = 4)
                        let joined =
                            Expression.Call(groupJoin.MakeGenericMethod(a.Type, elemType, outerKey.ReturnType, pairType), mc.Arguments.[0], inner,
                                Expression.Quote outerKey, Expression.Quote innerKey, Expression.Quote pairSel) :> Expression
                        let p = Expression.Parameter(pairType, "p")
                        let defaultIfEmpty = typeof<Enumerable>.GetMethods() |> Array.find (fun m -> m.Name = "DefaultIfEmpty" && m.GetParameters().Length = 1)
                        let perGroup =
                            Expression.Lambda(typedefof<Func<_, _>>.MakeGenericType(pairType, groupType),
                                Expression.Call(defaultIfEmpty.MakeGenericMethod elemType, Expression.Property(p, "Item2")), [| p |])
                        let z = Expression.Parameter(elemType, "z")
                        let result =
                            match resSel with
                            | Some r ->
                                let map = Dictionary<ParameterExpression, Expression>(HashIdentity.Reference)
                                map.[r.Parameters.[0]] <- Expression.Property(p, "Item1")
                                map.[r.Parameters.[1]] <- z
                                ParameterReplacer(map).Visit r.Body
                            | None -> z :> Expression
                        let selectMany =
                            typeof<Queryable>.GetMethods()
                            |> Array.find (fun m ->
                                m.Name = "SelectMany" && m.GetParameters().Length = 3
                                && (m.GetParameters().[1].ParameterType.GetGenericArguments().[0]).GetGenericArguments().Length = 2)
                        Some(Expression.Call(selectMany.MakeGenericMethod(pairType, elemType, result.Type), joined,
                                Expression.Quote perGroup, Expression.Quote(Expression.Lambda(result, [| p; z |]))) :> Expression)
                | _ -> None
            | _ -> None

    /// Replaces the items of one AnonymousObject parameter (`after.Item1`, …) by the values it was built of; any other
    /// use of the parameter is noted (the replacement then does not stand).
    type private ItemReplacer(parameter: ParameterExpression, items: Map<string, Expression>) =
        inherit ExpressionVisitor()

        member val OtherUse = false with get, set

        override this.VisitMember(node: MemberExpression) =
            match node.Expression with
            | :? ParameterExpression as p when p = parameter && items.ContainsKey node.Member.Name -> items.[node.Member.Name]
            | _ -> base.VisitMember node

        override this.VisitParameter(node: ParameterExpression) =
            if node = parameter then this.OtherUse <- true
            base.VisitParameter node

    /// <summary>
    /// F# 11's selection in two steps (<c>query { … select {| … |} }</c>): the row first built as an AnonymousObject,
    /// then the result made of its items (<c>Select(Select(s, x => new AnonymousObject(a, b)), after => f(after.Item1,
    /// after.Item2))</c>). One selection of the result from the source row (<c>Select(s, x => f(a, b))</c>), when the
    /// result uses the AnonymousObject only through its items.
    /// </summary>
    let rec private tryFuseAnonymousObjectSelect (source: Expression) (outer: LambdaExpression) : Expression option =
        match source with
        // `select (…); take n` builds the AnonymousObject rows, takes some, then makes the result: Take and Skip keep the rows
        // as they are, so the result is made first and taken after.
        | :? MethodCallExpression as cut when
            cut.Method.DeclaringType = typeof<Queryable> && (cut.Method.Name = "Take" || cut.Method.Name = "Skip")
            && cut.Arguments.Count = 2 && cut.Arguments.[1].Type = typeof<int>
            ->
            tryFuseAnonymousObjectSelect cut.Arguments.[0] outer
            |> Option.map (fun fused ->
                let made = cut.Method.GetGenericMethodDefinition().MakeGenericMethod [| outer.ReturnType |]
                Expression.Call(null, made, fused, cut.Arguments.[1]) :> Expression)
        | _ -> tryFuseAnonymousObjectSelectAt source outer |> Option.orElseWith (fun () -> tryDropUnreadSequences source outer)

    and private tryFuseAnonymousObjectSelectAt (source: Expression) (outer: LambdaExpression) : Expression option =
        // The selector, and the operator's types and arguments before and after it.
        let maker =
            match source with
            | :? MethodCallExpression as inner when (inner.Method.DeclaringType = typeof<Queryable> || inner.Method.DeclaringType = typeof<Enumerable>) && outer.Parameters.Count = 1 ->
                match inner.Method.Name, inner.Arguments.Count with
                | "Select", 2 -> Some(inner, 1)
                // The pairs of a row and its group, made into the items already.
                | "GroupJoin", (5 | 6) -> Some(inner, 4)
                | _ -> None
            | _ -> None
        match maker |> Option.map (fun (inner, place) -> inner, place, unwrapQuote inner.Arguments.[place]) with
        | Some(inner, place, (:? LambdaExpression as innerLambda)) when innerLambda.Parameters.Count = (if place = 1 then 1 else 2) ->
            match unwrapQuote innerLambda.Body with
            | :? NewExpression as ne when ne.Type.Name.StartsWith "AnonymousObject" ->
                let replacer = ItemReplacer(outer.Parameters.[0], extractMemberMap ne)
                let body = replacer.Visit outer.Body
                if replacer.OtherUse then
                    None
                else
                    let fused = Expression.Lambda(betaReduce body, innerLambda.Parameters)
                    let types = inner.Method.GetGenericArguments()
                    let made = inner.Method.GetGenericMethodDefinition().MakeGenericMethod [| yield! Array.take (types.Length - 1) types; fused.ReturnType |]
                    let selector = if inner.Method.DeclaringType = typeof<Queryable> then Expression.Quote fused :> Expression else fused :> Expression
                    Some(Expression.Call(null, made, inner.Arguments |> Seq.mapi (fun i a -> if i = place then selector else a)) :> Expression)
            | _ -> None
        | _ -> None

    /// <summary>
    /// F#'s row beside each element of its sequence, with a value of its own (<c>for n in ns do let s = f n in select
    /// (x.Id, s)</c>: <c>SelectMany(src, p => p.Item2, (p, n) => new AnonymousObject(p.Item1, p.Item2, n, f(n))).Select(t =>
    /// (t.Item1.Id, t.Item4))</c>): the sequences in its items that the selection after it does not read (the group of a
    /// join, which the engine cannot hold as a value) left out of it. Only where an item is computed: rows of member reads
    /// alone the stages after them take apart as they are.
    /// </summary>
    and private tryDropUnreadSequences (source: Expression) (outer: LambdaExpression) : Expression option =
        match source with
        | :? MethodCallExpression as many when
            many.Method.DeclaringType = typeof<Queryable> && many.Method.Name = "SelectMany" && many.Arguments.Count = 3 && outer.Parameters.Count = 1
            ->
            match unwrapQuote many.Arguments.[2] with
            | :? LambdaExpression as result when result.Parameters.Count = 2 ->
                match result.Body with
                | :? NewExpression as made when made.Type.Name.StartsWith "AnonymousObject" && made.Arguments.Count > 1 ->
                    let row = outer.Parameters.[0]
                    let read = HashSet<string>()
                    let mutable otherUse = false
                    { new ExpressionVisitor() with
                        override this.VisitMember(node: MemberExpression) =
                            match node.Expression with
                            | :? ParameterExpression as p when p = row -> read.Add node.Member.Name |> ignore; node :> Expression
                            | _ -> base.VisitMember node
                        override this.VisitParameter(node: ParameterExpression) =
                            if node = row then otherUse <- true
                            node :> Expression }.Visit outer.Body
                    |> ignore
                    let rec isRead (e: Expression) =
                        match e with
                        | :? ParameterExpression -> true
                        | :? MemberExpression as m -> not (isNull m.Expression) && isRead m.Expression
                        | _ -> false
                    let isSequence (t: Type) = t <> typeof<string> && typeof<Collections.IEnumerable>.IsAssignableFrom t
                    let items = made.Arguments |> Seq.mapi (fun i a -> $"Item{i + 1}", a) |> List.ofSeq
                    let kept = items |> List.filter (fun (name, a) -> read.Contains name || not (isSequence a.Type))
                    if otherUse || kept.Length = items.Length || kept.IsEmpty || items |> List.forall (snd >> isRead) then
                        None
                    else
                        let keptType =
                            made.Type.Assembly.GetType($"Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject`{kept.Length}")
                                .MakeGenericType [| for _, a in kept -> a.Type |]
                        let members = [| for i in 1 .. kept.Length -> keptType.GetProperty $"Item{i}" :> MemberInfo |]
                        let keptMade = Expression.New(keptType.GetConstructor [| for _, a in kept -> a.Type |], [ for _, a in kept -> a ], members)
                        let types = many.Method.GetGenericArguments()
                        let keptMany =
                            Expression.Call(
                                null,
                                many.Method.GetGenericMethodDefinition().MakeGenericMethod [| types.[0]; types.[1]; keptType |],
                                many.Arguments.[0],
                                many.Arguments.[1],
                                Expression.Quote(Expression.Lambda(keptMade, result.Parameters)))
                        let keptRow = Expression.Parameter(keptType, row.Name)
                        let places = kept |> List.mapi (fun i (name, _) -> name, Expression.Property(keptRow, $"Item{i + 1}") :> Expression) |> Map.ofList
                        let body = ItemReplacer(row, places).Visit outer.Body
                        let select =
                            typeof<Queryable>.GetMethods()
                            |> Array.find (fun m -> m.Name = "Select" && m.GetParameters().[1].ParameterType.GetGenericArguments().[0].GetGenericArguments().Length = 2)
                        Some(Expression.Call(null, select.MakeGenericMethod(keptType, outer.ReturnType), keptMany, Expression.Quote(Expression.Lambda(body, keptRow))) :> Expression)
                | _ -> None
            | _ -> None
        | _ -> None

    /// <summary>
    /// A condition after F#'s row of a <c>let</c> (<c>Where(Select(s, x => new AnonymousObject(x, x.Rest.Item1, …)), t => t.Item2
    /// &gt; 4)</c>) that reads only members of it standing for member reads of the source row: the condition on the source row
    /// first (<c>Select(Where(s, x => x.Rest.Item1 &gt; 4), x => new AnonymousObject(…))</c>). The row then stands next to the
    /// selection after it, which takes it apart. The values are member reads, so nothing is computed twice.
    /// </summary>
    let private tryWhereBeforeLetRow (call: MethodCallExpression) : Expression option =
        let rec readsMembersOf (row: ParameterExpression) (e: Expression) =
            match unwrapQuote e with
            | :? ParameterExpression as p -> p = row
            | :? MemberExpression as m -> not (isNull m.Expression) && readsMembersOf row m.Expression
            | _ -> false
        if call.Method.DeclaringType <> typeof<Queryable> || call.Method.Name <> "Where" || call.Arguments.Count <> 2 then
            None
        else
            match unwrapQuote call.Arguments.[1], call.Arguments.[0] with
            | (:? LambdaExpression as condition), (:? MethodCallExpression as select) when
                condition.Parameters.Count = 1 && select.Method.DeclaringType = typeof<Queryable> && select.Method.Name = "Select" && select.Arguments.Count = 2
                ->
                match unwrapQuote select.Arguments.[1] with
                | :? LambdaExpression as made when made.Parameters.Count = 1 ->
                    match unwrapQuote made.Body with
                    | :? NewExpression as ne when ne.Type.Name.StartsWith "AnonymousObject" ->
                        let reads = extractMemberMap ne |> Map.filter (fun _ value -> readsMembersOf made.Parameters.[0] value)
                        let replacer = ItemReplacer(condition.Parameters.[0], reads)
                        let body = replacer.Visit condition.Body
                        if replacer.OtherUse then
                            None
                        else
                            let rowType = made.Parameters.[0].Type
                            let where = Expression.Call(typeof<Queryable>, "Where", [| rowType |], select.Arguments.[0], Expression.Quote(Expression.Lambda(body, made.Parameters)))
                            Some(Expression.Call(null, select.Method, where, select.Arguments.[1]) :> Expression)
                    | _ -> None
                | _ -> None
            | _ -> None

    /// Replaces F#'s wrappers of one group parameter (<c>new Grouping(g.Key, g.Select(v => f v))</c>, or over <c>g</c>
    /// itself), wherever they stand, by a group whose elements are the converted ones already, and notes the conversion
    /// they share. The replacement does not stand when two wrappers convert differently, or the group is used otherwise
    /// than by its key.
    type private GroupingUnwrapper(group: ParameterExpression) =
        inherit ExpressionVisitor()

        let isGroup (e: Expression) =
            match unwrapQuote e with
            | :? ParameterExpression as p -> p = group
            | _ -> false

        let isKey (e: Expression) =
            match unwrapQuote e with
            | :? MemberExpression as m -> m.Member.Name = "Key" && isGroup m.Expression
            | _ -> false

        /// The wrapper's conversion of the elements (None: none); ValueNone when it is no wrapper of this group.
        let tryWrapper (ne: NewExpression) =
            if
                isNull ne.Type.FullName
                || not (ne.Type.FullName.Contains "Grouping")
                || ne.Arguments.Count <> 2
                || not (isKey ne.Arguments.[0])
            then
                ValueNone
            else
                match unwrapQuote ne.Arguments.[1] with
                | e when isGroup e -> ValueSome None
                | :? MethodCallExpression as select when
                    select.Method.Name = "Select" && select.Arguments.Count = 2 && isGroup select.Arguments.[0]
                    ->
                    match unwrapQuote select.Arguments.[1] with
                    | :? LambdaExpression as conversion when conversion.Parameters.Count = 1 -> ValueSome(Some conversion)
                    | _ -> ValueNone
                | _ -> ValueNone

        let same (a: LambdaExpression option) (b: LambdaExpression option) =
            match a, b with
            | None, None -> true
            | Some a, Some b -> ExpressionEqualityComparer.Instance.Equals(a, b)
            | _ -> false

        /// The group of converted elements, once a wrapper was found.
        member val Unwrapped: ParameterExpression = null with get, set
        member val Conversion: LambdaExpression option = None with get, set
        member val Stands = true with get, set

        override this.VisitNew(node: NewExpression) =
            match tryWrapper node with
            | ValueNone -> base.VisitNew node
            | ValueSome conversion ->
                if isNull this.Unwrapped then
                    let key = group.Type.GetGenericArguments().[0]
                    let element =
                        match conversion with
                        | Some c -> c.ReturnType
                        | None -> group.Type.GetGenericArguments().[1]
                    this.Unwrapped <- Expression.Parameter(typedefof<IGrouping<_, _>>.MakeGenericType(key, element), group.Name)
                    this.Conversion <- conversion
                elif not (same this.Conversion conversion) then
                    this.Stands <- false
                this.Unwrapped :> Expression

        override this.VisitMember(node: MemberExpression) =
            if isKey node && not (isNull this.Unwrapped) then
                Expression.Property(this.Unwrapped, "Key") :> Expression
            else
                base.VisitMember node

        override this.VisitParameter(node: ParameterExpression) =
            if node = group then this.Stands <- false
            base.VisitParameter node

    /// <summary>
    /// F#'s groups of converted elements (<c>groupValBy {| … |} key into g</c>): the elements are grouped as
    /// AnonymousObjects, and each group wrapped to give the result's elements, at once or inside the row a later
    /// <c>let</c> builds. The conversion joins the element selector of the group-by, and the wrappers go:
    /// <c>GroupBy(s, k, x => e).Select(g => …Grouping(g.Key, g.Select(v => f v))…)</c> is
    /// <c>GroupBy(s, k, x => f e).Select(g => …g…)</c>.
    /// </summary>
    let private tryUnwrapGroupings (source: Expression) (selector: LambdaExpression) : Expression option =
        let isGroupBy (m: MethodInfo) =
            (m.DeclaringType = typeof<Queryable> || m.DeclaringType = typeof<Enumerable>) && m.Name = "GroupBy"
        match unwrapQuote source with
        | :? MethodCallExpression as groupBy when
            selector.Parameters.Count = 1
            && isGroupBy groupBy.Method
            && groupBy.Method.IsGenericMethod
            // GroupBy(source, key) and GroupBy(source, key, element): not the ones with a result selector or a comparer.
            && ScopeNavigation.isGroupingType selector.Parameters.[0].Type
            && (groupBy.Arguments.Count = 2 || (groupBy.Arguments.Count = 3 && groupBy.Method.GetGenericArguments().Length = 3))
            ->
            // Twice: the first pass finds the conversion, and with it the new parameter that every use of the key takes.
            let unwrapper = GroupingUnwrapper selector.Parameters.[0]
            unwrapper.Visit selector.Body |> ignore
            if isNull unwrapper.Unwrapped then
                None
            else
                unwrapper.Stands <- true
                let body = unwrapper.Visit selector.Body
                if not unwrapper.Stands then
                    None
                else
                    let grouped =
                        match unwrapper.Conversion with
                        | None -> Some(groupBy :> Expression)
                        | Some conversion ->
                            let element =
                                if groupBy.Arguments.Count = 2 then
                                    Some conversion
                                else
                                    match unwrapQuote groupBy.Arguments.[2] with
                                    | :? LambdaExpression as first when first.Parameters.Count = 1 ->
                                        // f over the items of the AnonymousObject first builds, or over its value whole.
                                        let items =
                                            match unwrapQuote first.Body with
                                            | :? NewExpression as ne when ne.Type.Name.StartsWith "AnonymousObject" -> extractMemberMap ne
                                            | _ -> Map.empty
                                        let byItems = ItemReplacer(conversion.Parameters.[0], items)
                                        let converted = byItems.Visit conversion.Body
                                        let converted =
                                            if not byItems.OtherUse then
                                                converted
                                            else
                                                let whole = Dictionary<ParameterExpression, Expression>(HashIdentity.Reference)
                                                whole.[conversion.Parameters.[0]] <- first.Body
                                                ParameterReplacer(whole).Visit conversion.Body
                                        Some(Expression.Lambda(betaReduce converted, first.Parameters))
                                    | _ -> None
                            element
                            |> Option.map (fun element ->
                                let generic = groupBy.Method.GetGenericArguments()
                                let method = queryableGroupBy3Method.MakeGenericMethod(generic.[0], generic.[1], element.ReturnType)
                                Expression.Call(null, method, groupBy.Arguments.[0], groupBy.Arguments.[1], Expression.Quote element) :> Expression)
                    grouped
                    |> Option.map (fun grouped ->
                        if obj.ReferenceEquals(body, unwrapper.Unwrapped) then
                            grouped
                        else
                            let selector = Expression.Lambda(body, unwrapper.Unwrapped)
                            let select =
                                typeof<Queryable>.GetMethods()
                                |> Array.find (fun m ->
                                    m.Name = "Select"
                                    && m.GetParameters().[1].ParameterType.GetGenericArguments().[0].GetGenericArguments().Length = 2)
                            Expression.Call(
                                null,
                                select.MakeGenericMethod(unwrapper.Unwrapped.Type, selector.ReturnType),
                                grouped,
                                Expression.Quote selector
                            )
                            :> Expression)
        | _ -> None

    /// 2. PipelineNormalizer:
    /// - Strips redundant identity projections (e.g. .Select(_arg => new AnonymousObject(_arg.Item1, ...)))
    /// - Flattens F# synthetic Grouping wrappers (e.g. .GroupBy(...).Select(g => new Grouping(g.Key, g.Select(...))))
    type private PipelineNormalizer() =
        inherit ExpressionVisitor()

        override this.VisitMethodCall(mc: MethodCallExpression) =
            match
                tryRewriteQuotationToLambda mc
                |> Option.orElseWith (fun () -> tryRewriteIsNull mc)
                |> Option.orElseWith (fun () -> tryRewriteCollectionContains mc)
            with
            | Some rewritten -> this.Visit rewritten
            | None ->
                let visitedMc = base.VisitMethodCall(mc) :?> MethodCallExpression
                match tryUnnestSelectMany visitedMc with
                | Some flat -> flat
                | None -> this.NormalizeVisitedCall visitedMc

        member private this.NormalizeVisitedCall(visitedMc: MethodCallExpression) : Expression =
            match tryWhereBeforeLetRow visitedMc with
            | Some moved -> this.Visit moved
            | None -> this.NormalizeVisitedCallAt visitedMc

        member private this.NormalizeVisitedCallAt(visitedMc: MethodCallExpression) : Expression =
            // Check if this method call is Queryable.Select or Enumerable.Select
            if (visitedMc.Method.DeclaringType = typeof<Queryable> || visitedMc.Method.DeclaringType = typeof<Enumerable>)
               && visitedMc.Method.Name = "Select"
               && visitedMc.Arguments.Count = 2 then

                let source = visitedMc.Arguments.[0]
                let selArg = unwrapQuote visitedMc.Arguments.[1]

                match selArg with
                // 0. F# 11's two-step selection, fused into one (see tryFuseAnonymousObjectSelect)
                | :? LambdaExpression as l when (tryFuseAnonymousObjectSelect source l).IsSome ->
                    this.NormalizeVisitedCall((tryFuseAnonymousObjectSelect source l).Value :?> MethodCallExpression)

                // 1. Redundant Identity Projection Stripper
                | :? LambdaExpression as l when isIdentityProjection l ->
                    source

                // 2. F# Grouping Wrapper Flattener (see tryUnwrapGroupings)
                | :? LambdaExpression as l when (tryUnwrapGroupings source l).IsSome ->
                    (tryUnwrapGroupings source l).Value

                // 3. A selection over a GroupJoin's pairs, fused into its result selector
                | :? LambdaExpression as l when l.Parameters.Count = 1 ->
                    let pTuple = l.Parameters.[0]
                    let sourceUnwrapped = unwrapQuote source

                    match sourceUnwrapped with
                    | :? MethodCallExpression as gjMc when
                        (gjMc.Method.DeclaringType = typeof<Queryable> || gjMc.Method.DeclaringType = typeof<Enumerable>)
                        && gjMc.Method.Name = "GroupJoin"
                        && (gjMc.Arguments.Count = 5 || gjMc.Arguments.Count = 6) ->

                        let joinResSel = unwrapQuote gjMc.Arguments.[4]
                        match joinResSel with
                        | :? LambdaExpression as joinResLambda when isIdentityPairing joinResLambda ->
                            let pOuter = joinResLambda.Parameters.[0]
                            let pInner = joinResLambda.Parameters.[1]
                            let fusedBody = GroupJoinSelectorSubstitutor(pTuple, pOuter, pInner, joinResLambda.Body).Visit(l.Body)
                            let fusedBodyReduced = betaReduce fusedBody
                            let fusedLambda = Expression.Lambda(fusedBodyReduced, joinResLambda.Parameters)

                            let tOuter = gjMc.Method.GetGenericArguments().[0]
                            let tInner = gjMc.Method.GetGenericArguments().[1]
                            let tKey = gjMc.Method.GetGenericArguments().[2]
                            let tResult = fusedLambda.ReturnType

                            if gjMc.Arguments.Count = 5 then
                                let gm = queryableGroupJoin5Method.MakeGenericMethod(tOuter, tInner, tKey, tResult)
                                Expression.Call(null, gm, gjMc.Arguments.[0], gjMc.Arguments.[1], gjMc.Arguments.[2], gjMc.Arguments.[3], fusedLambda) :> Expression
                            else
                                let gm = queryableGroupJoin6Method.MakeGenericMethod(tOuter, tInner, tKey, tResult)
                                Expression.Call(null, gm, gjMc.Arguments.[0], gjMc.Arguments.[1], gjMc.Arguments.[2], gjMc.Arguments.[3], fusedLambda, gjMc.Arguments.[5]) :> Expression
                        | _ -> visitedMc :> Expression
                    | _ -> visitedMc :> Expression
                | _ -> visitedMc :> Expression
            else
                visitedMc :> Expression

    /// The parameters of the lambdas within an expression, and those it reads that no lambda within it declares.
    let private parametersOf (e: Expression) : HashSet<ParameterExpression> * HashSet<ParameterExpression> =
        let declared, read = HashSet<ParameterExpression>(HashIdentity.Reference), HashSet<ParameterExpression>(HashIdentity.Reference)
        { new ExpressionVisitor() with
            override _.VisitLambda(node: Expression<'D>) =
                declared.UnionWith node.Parameters
                base.VisitLambda node
            override _.VisitParameter node =
                read.Add node |> ignore
                node }.Visit e |> ignore
        read.ExceptWith declared
        declared, read

    /// 3. StreamBindingCollector：Track parameters by reference, with fallback to ParamName and TypeName
    type private StreamBindingCollector(bindings: Dictionary<string, NewExpression>, paramBindings: Dictionary<ParameterExpression, NewExpression>, makers: Dictionary<NewExpression, LambdaExpression>) =
        inherit ExpressionVisitor()

        let mutable lastStreamNewExpr: NewExpression option = None

        let registerBinding (p: ParameterExpression) (ne: NewExpression) =
            if isTupleOrAnon p.Type then
                paramBindings.[p] <- ne

                if not (String.IsNullOrEmpty p.Name) then
                    bindings.[p.Name] <- ne

                if not (String.IsNullOrEmpty p.Type.Name) then
                    bindings.[p.Type.Name] <- ne

        override this.VisitMethodCall(mc: MethodCallExpression) =
            if mc.Arguments.Count >= 1 then
                this.Visit(mc.Arguments.[0]) |> ignore

            let currentUpstreamNew = lastStreamNewExpr

            for i in 1 .. mc.Arguments.Count - 1 do
                let argUnwrapped = unwrapQuote mc.Arguments.[i]

                match argUnwrapped with
                | :? LambdaExpression as l ->
                    match currentUpstreamNew with
                    | Some ne ->
                        for p in l.Parameters do
                            registerBinding p ne
                    | None -> ()

                    let rec findNestedNewExpr (e: Expression) : NewExpression option =
                        match unwrapQuote e with
                        | :? NewExpression as ne when isTupleOrAnon ne.Type -> Some ne
                        | :? MethodCallExpression as subMc ->
                            subMc.Arguments
                            |> Seq.rev
                            |> Seq.map unwrapQuote
                            |> Seq.tryPick (function
                                | :? LambdaExpression as subL -> findNestedNewExpr subL.Body
                                | subE -> findNestedNewExpr subE)
                        | _ -> None

                    let bodyUnwrapped = unwrapQuote l.Body

                    let isJoinMethod =
                        mc.Method.Name = "Join"
                        || mc.Method.Name = "GroupJoin"
                        || mc.Method.Name = "LeftJoin"
                        || mc.Method.Name = "RightJoin"
                        || mc.Method.Name = "FullJoin"
                        || mc.Method.Name = "JoinAsOf"
                        || mc.Method.Name = "AsOfJoin"
                        || mc.Method.Name = "AsOfLeftJoin"

                    match findNestedNewExpr bodyUnwrapped with
                    | Some newNe when not isJoinMethod ->
                        makers.[newNe] <- l
                        lastStreamNewExpr <- Some newNe
                    | _ ->
                        if isJoinMethod then
                            lastStreamNewExpr <- None
                | _ -> ()

            mc :> Expression

    /// 4. LetInliner: Flatten tupledArg.Item8.Item1 or tupledArg.Rest.Item1 into inlined expressions
    type private LetInliner(bindings: Dictionary<string, NewExpression>, paramBindings: Dictionary<ParameterExpression, NewExpression>, makers: Dictionary<NewExpression, LambdaExpression>) =
        inherit ExpressionVisitor()

        let visitingMembers = HashSet<Expression>(HashIdentity.Reference)

        let tryGetBinding (p: ParameterExpression) =
            match paramBindings.TryGetValue(p) with
            | true, ne -> Some ne
            | false, _ ->
                if not (String.IsNullOrEmpty p.Name) && bindings.ContainsKey(p.Name) then
                    Some bindings.[p.Name]
                elif not (String.IsNullOrEmpty p.Type.Name) && bindings.ContainsKey(p.Type.Name) then
                    Some bindings.[p.Type.Name]
                else
                    None

        let tryFindMember (memberMap: Map<string, Expression>) (name: string) =
            match memberMap.TryFind name with
            | Some childExpr -> Some childExpr
            | None when name = "Item8" -> memberMap.TryFind "Rest"
            | None when name = "Rest" -> memberMap.TryFind "Item8"
            | None -> None

        override this.VisitMember(node: MemberExpression) =
            if visitingMembers.Contains node then
                base.VisitMember node
            else
                visitingMembers.Add node |> ignore
                try
                    let visitedExpr = this.Visit node.Expression
                    let unwrappedExpr = unwrapQuote visitedExpr

                    match unwrappedExpr with
                    | :? NewExpression as ne when isTupleOrAnon ne.Type ->
                        let memberMap = extractMemberMap ne

                        match tryFindMember memberMap node.Member.Name with
                        | Some childExpr -> this.Visit childExpr
                        | None -> Expression.MakeMemberAccess(visitedExpr, node.Member) :> Expression

                    | :? ParameterExpression as p when (tryGetBinding p).IsSome ->
                        let ne = (tryGetBinding p).Value
                        let memberMap = extractMemberMap ne

                        match tryFindMember memberMap node.Member.Name with
                        | Some childExpr ->
                            let unwrappedChild = unwrapQuote childExpr

                            match unwrappedChild with
                            | :? NewExpression as childNe when isTupleOrAnon childNe.Type ->
                                let paramMap = Dictionary<Expression, Expression>(ExpressionEqualityComparer.Instance)
                                let parentMap = extractMemberMap ne

                                for KeyValue(itemName, itemArg) in parentMap do
                                    if itemName <> node.Member.Name && not (itemName = "Rest" && node.Member.Name = "Item8") && not (itemName = "Item8" && node.Member.Name = "Rest") then
                                        let pAccess = memberNamed p itemName :> Expression
                                        paramMap.[itemArg] <- pAccess
                                        let unwrappedArg = unwrapQuote itemArg
                                        if not (obj.ReferenceEquals(unwrappedArg, itemArg)) then
                                            paramMap.[unwrappedArg] <- pAccess

                                let remappedChildNe = StructuralExpressionReplacer(paramMap).Visit(childNe)
                                // What the row's other members do not hold reads the row before it, which this lambda does not know.
                                let readsRowBefore =
                                    match makers.TryGetValue ne with
                                    | true, maker -> (snd (parametersOf remappedChildNe)).Overlaps(fst (parametersOf maker))
                                    | _ -> false
                                if readsRowBefore then Expression.MakeMemberAccess(visitedExpr, node.Member) else this.Visit remappedChildNe
                            | _ -> Expression.MakeMemberAccess(visitedExpr, node.Member) :> Expression
                        | None -> Expression.MakeMemberAccess(visitedExpr, node.Member) :> Expression

                    | _ ->
                        if visitedExpr = node.Expression then
                            node :> Expression
                        else
                            Expression.MakeMemberAccess(visitedExpr, node.Member) :> Expression
                finally
                    visitingMembers.Remove node |> ignore

    /// Main rewrite entry point for F# LINQ expressions
    let rewrite (expr: Expression) : Expression =
        let reduced = betaReduce expr
        let normalized = PipelineNormalizer().Visit reduced

        let bindings = Dictionary<string, NewExpression>()
        let paramBindings = Dictionary<ParameterExpression, NewExpression>(HashIdentity.Reference)
        let makers = Dictionary<NewExpression, LambdaExpression>(HashIdentity.Reference)
        let collector = StreamBindingCollector(bindings, paramBindings, makers)
        collector.Visit normalized |> ignore

        let inliner = LetInliner(bindings, paramBindings, makers)
        let inlined = inliner.Visit normalized

        let postReduced = betaReduce inlined
        PipelineNormalizer().Visit postReduced

    /// A SelectMany whose per-row sequence continues with element-wise operators (see tryUnnestSelectMany).
    let private isNestedSelectMany (mc: MethodCallExpression) =
        mc.Method.Name = "SelectMany"
        && mc.Arguments.Count = 3
        && match unwrapQuote mc.Arguments.[1] with
           | :? LambdaExpression as l ->
               match l.Body with
               | :? MethodCallExpression as body -> isSequenceOperator body.Method && body.Method.IsGenericMethod && isElementWise body.Method
               | _ -> false
           | _ -> false

    /// Fast-path scanner checking if an expression contains F#-specific constructs
    /// (e.g. Quotations, curried FSharpFunc closures, F# operators, nested SelectMany chains, or tuples >= 8 items).
    let rec needsRewrite (expr: Expression) : bool =
        match expr with
        | null -> false
        | :? MethodCallExpression as mc ->
            if mc.Method.Name = "QuotationToLambdaExpression"
               || isNestedSelectMany mc
               || mc.Method.Name = "Invoke"
               || isFSharpContains mc.Method
               || not (isNull mc.Method.DeclaringType)
                  && (mc.Method.DeclaringType.FullName = "Microsoft.FSharp.Collections.SeqModule"
                      || mc.Method.DeclaringType.FullName = "Microsoft.FSharp.Collections.ListModule"
                      || mc.Method.DeclaringType.FullName = "Microsoft.FSharp.Collections.ArrayModule")
               || ReflectedMembers.isExpandable mc.Method
               || isCoreMethod "Operators" mc.Method
               || isCoreMethod "OptionModule" mc.Method
               || isCoreMethod "ValueOption" mc.Method
               || isCoreMethod "StringModule" mc.Method && (mc.Method.Name = "Exists" || mc.Method.Name = "ForAll" || mc.Method.Name = "Concat")
               || mc.Method.Name = "GroupBy" && mc.Method.GetGenericArguments().Length = 3 then
                true
            else
                not (isNull mc.Object) && needsRewrite mc.Object
                || mc.Arguments |> Seq.exists needsRewrite
        | :? MemberExpression as me ->
            if me.Member.Name = "Item8" || me.Member.Name = "Rest" || (me.Expression :? NewExpression && isTupleOrAnon me.Expression.Type)
               || not (isNull me.Expression) && me.Expression.Type.IsGenericType && me.Expression.Type.GetGenericTypeDefinition() = typedefof<list<_>> then
                true
            elif (match me.Member with
                  | :? PropertyInfo as p when not (isNull me.Expression) && p.CanRead -> ReflectedMembers.isExpandable p.GetMethod
                  | _ -> false) then
                true
            else
                not (isNull me.Expression) && needsRewrite me.Expression
        | :? NewExpression as ne ->
            // The rows of an F# query, whose result the compiler makes of them in a selection of its own.
            if ne.Arguments.Count >= 8 || ne.Type.Name.StartsWith "AnonymousObject" || (anonymousRecordMembers ne).IsSome then
                true
            else
                ne.Arguments |> Seq.exists needsRewrite
        | :? LambdaExpression as le ->
            needsRewrite le.Body
        | :? UnaryExpression as ue ->
            needsRewrite ue.Operand
        | :? BinaryExpression as be ->
            Microsoft.FSharp.Reflection.FSharpType.IsTuple be.Left.Type
            || not (isNull be.Method) && Microsoft.FSharp.Reflection.FSharpType.IsRecord be.Left.Type
            || needsRewrite be.Left || needsRewrite be.Right
        | :? ConditionalExpression as ce ->
            needsRewrite ce.Test || needsRewrite ce.IfTrue || needsRewrite ce.IfFalse
        | :? InvocationExpression
        | :? BlockExpression -> // F# 11's tuple patterns (see isLetBlock)
            true
        | :? MemberInitExpression as mie ->
            needsRewrite mie.NewExpression
            || mie.Bindings |> Seq.exists (function
               | :? MemberAssignment as ma -> needsRewrite ma.Expression
               | _ -> false)
        | :? NewArrayExpression as nae ->
            nae.Expressions |> Seq.exists needsRewrite
        | _ -> false

    let private ofFSharp = System.Collections.Concurrent.ConcurrentDictionary<Type, bool>()

    /// Whether F# made the type: one of FSharp.Core, or a record, a union or a module of an F# project.
    let private isOfFSharp (t: Type) =
        not (isNull t)
        && ofFSharp.GetOrAdd(t, fun t -> t.Assembly = typeof<CompilationMappingAttribute>.Assembly || t.IsDefined(typeof<CompilationMappingAttribute>, false))

    /// Whether F# wrote the query: it calls a function or makes or reads a value of F#, or holds what C# writes into no tree (a block, a System.Tuple).
    let isWrittenInFSharp (expr: Expression) : bool =
        let mutable found = false
        { new ExpressionVisitor() with
            override this.Visit(e: Expression) = if found then e else base.Visit e
            override this.VisitMethodCall(call: MethodCallExpression) =
                if isOfFSharp call.Method.DeclaringType then found <- true
                base.VisitMethodCall call
            override this.VisitNew(made: NewExpression) =
                if isOfFSharp made.Type || made.Type.IsGenericType && not made.Type.IsValueType && typeof<System.Runtime.CompilerServices.ITuple>.IsAssignableFrom made.Type then found <- true
                base.VisitNew made
            override this.VisitMember(read: MemberExpression) =
                if isOfFSharp read.Member.DeclaringType then found <- true
                base.VisitMember read
            override this.VisitBlock(block: BlockExpression) =
                found <- true
                block
            override this.VisitExtension(e: Expression) = e
        }.Visit expr
        |> ignore
        found
