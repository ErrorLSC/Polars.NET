namespace Kaminari.Samidare

open Kaminari.Samidare.IR
open System
open System.Linq.Expressions
open Kaminari.Sazanami.Marshalling

[<AutoOpen>]
module internal ExprTranslator =

    /// Whether a translation is the same wherever its node is: it holds no callback (each place it is written in calls
    /// it, under the guards of that place), no subquery (each draws its own scope and names) and no outer row.
    let rec private translatesAlike (known: System.Collections.Generic.Dictionary<ScalarExpr, bool>) (translated: ScalarExpr) : bool =
        match known.TryGetValue translated with
        | true, answer -> answer
        | _ ->
            let answer =
                match translated with
                | ScalarExpr.Udf _
                | ScalarExpr.Subquery _
                | ScalarExpr.OuterColumn _ -> false
                | _ -> ScalarExprOps.children translated |> List.forall (translatesAlike known)
            known.[translated] <- answer
            answer

    /// Root entrypoint for translating LINQ Expression AST nodes to pure, symbolic ScalarExpr trees. A node met again
    /// in the same context (an Expression instance in several places, as expression builders make) gives the
    /// translation made the first time, the same object: written out per path, k levels of a value read twice would be
    /// translated 2^k times.
    let private (|ListLiteral|_|) (expr: Expression) = ListTranslator.tryListLiteral expr
    let private (|SpanAsEnumerable|_|) (expr: Expression) = ListTranslator.tryAsEnumerableCall expr
    let private (|ObjectListUnfold|_|) (expr: Expression) = ListTranslator.tryUnfoldObjectList expr

    /// A member of an object a list holds (a record, a class, an anonymous object or a tuple: a struct element): of the
    /// element a list function's lambda is given (`e.V` in `x.L.Count(e => e.V > 2)`), of one taken out of a list
    /// (`x.L[0].V`, `x.L.First().V`). The object and the member it reads (a member of a member is a struct field of it).
    let private (|ElementObjectMember|_|) (ctx: TranslationContext) (expr: Expression) : (Expression * string) option =
        let isObject (t: Type) =
            (ClrTypeHelper.IsStructType t || ClrTypeHelper.IsTupleOrAnonymousType t)
            && not (NullSemantics.isFSharpOptional t)
            && not (t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<Nullable<_>>)
        let rec isElementObject (e: Expression) =
            match ExpressionPatterns.unwrap e with
            // (A member of a member: never a column of the row of that name.)
            | :? MemberExpression as m when not (isNull m.Expression) && isObject m.Expression.Type -> isElementObject m.Expression
            | :? ParameterExpression as p -> (match ctx with TranslationContext.ListElement(name, _) -> p.Name = name | TranslationContext.Fold _ -> ctx.ContainsParam p.Name | _ -> false)
            | FoldTranslator.FoldInvocation _ -> true
            | ListOperators.GroupPart ctx _ -> true
            | e -> ListTranslator.isTakenFromList e
        match expr with
        | :? MemberExpression as m when not (isNull m.Expression) && isObject m.Expression.Type && isElementObject m.Expression ->
            Some(m.Expression, m.Member.Name)
        | _ -> None

    let rec tryTranslateToScalar (ctx: TranslationContext) (expr: Expression) : ScalarExpr option =
        match expr, CompilationScope.TryCurrent with
        | (:? ConstantExpression | :? ParameterExpression), _
        | _, None -> translateNode ctx expr
        | _, Some scope ->
            let key = scope.TranslationKeyOf(box ctx, expr)
            match scope.Translations.TryGetValue key with
            | true, translated -> Some translated
            | _ when scope.Untranslated.Contains key -> None
            | _ ->
                let translated = translateNode ctx expr
                match translated with
                | Some t when translatesAlike scope.Reusable t -> scope.Translations.[key] <- t
                | Some _ -> ()
                | None -> scope.Untranslated.Add key |> ignore
                translated

    /// In a lambda over a list's elements: an expression that reads the row the list is of and not the element, translated as
    /// around the lambda. None: it is no such expression.
    and private tryTranslateAroundElement (ctx: TranslationContext) (expr: Expression) : ScalarExpr option option =
        match ctx with
        | TranslationContext.ListElement(_, around)
        | TranslationContext.Fold(_, around) ->
            let free = ExpressionPatterns.freeParameters expr
            if free.IsEmpty || free |> Set.exists ctx.ContainsParam then None
            else Some(tryTranslateToScalar around expr |> Option.map ScalarExprOps.elementsFromWithin)
        | _ -> None

    and private translateNode (ctx: TranslationContext) (expr: Expression) : ScalarExpr option =
        let eval = tryTranslateToScalar
        try
            // Inside a subquery: an expression reading only the enclosing query's row (an OuterColumn).
            match SubqueryTranslator.tryTranslateOuterReference eval ctx expr with
            | Some s -> Some s
            | None ->
            match tryTranslateAroundElement ctx expr with
            | Some s -> s
            | None ->
            // A subquery (Any, Contains, an aggregate, an element of another source) as an IR subquery.
            match SubqueryTranslator.tryTranslateSubquery eval ctx expr with
            | Some s -> Some s
            | None ->
            match expr with
            // Functions of a window: read by what they are, whatever other methods of their names mean.
            | MethodCall(m, null, args) when ValueWindows.isMarker m && m.Name = "Scan" -> OperatorAndUdfTranslator.translateScan eval ctx args
            | MethodCall(m, null, args) when ValueWindows.isMarker m -> ValueWindows.translate eval ctx m args
            // 0. Row-level String Split exact index access: s.Split(sep)[idx] -> StrSplitExact + StructFieldByIndex
            | SplitIndexAccess(target, sep, idx) ->
                let n =
                    match CompilationScope.Current.SplitIndexHints with
                    | Some map ->
                        match map.TryFind(target.ToString(), sep) with
                        | Some maxIdx -> maxIdx
                        | None -> idx
                    | None -> idx

                match eval ctx target with
                | Some t ->
                    let splitS = ScalarExpr.Function(ScalarFunction.SplitExact, [ t; ScalarExpr.Literal(LiteralValue.String sep); ScalarExpr.Literal(LiteralValue.Int32 n) ], LogicalType.Unknown)
                    Some(ScalarExpr.Function(ScalarFunction.StructFieldByIndex, [ splitS; ScalarExpr.Literal(LiteralValue.Int32 idx) ], LogicalTypes.String))
                | _ -> None

            // 0. Dictionary members on a map column (before the indexer of a list)
            | MapInvocation invocation -> MapTranslator.translateMapInvocation eval ctx invocation

            // 1. Row-level List / Array operations
            | ArrayIndexOp(target, indexExpr) ->
                match eval ctx target, eval ctx indexExpr with
                | Some t, Some idx -> Some(ScalarExpr.Function(ScalarFunction.ListGet, [ ListTranslator.asElements target.Type t; idx ], LogicalType.Unknown))
                | _ -> None

            // 1. Regex operations
            | RegexInvocation invocation -> RegexTranslator.translateRegexInvocation eval ctx invocation

            // 1a. A list function over objects written out in place: the function over the values its lambda reads.
            | ObjectListUnfold unfolded -> eval ctx unfolded
            | FoldTranslator.FoldInvocation fold -> FoldTranslator.translate eval ctx fold
            // An object made of an item of a list; the items of one of its groups by a key, and the key.
            | FoldTranslator.ObjectOfItem eval ctx made -> Some made
            | ListOperators.GroupPart ctx part -> Some part
            // 1a'. LINQ's operators over lists by keys, and those that give a list of lists.
            | ListOperators.ListOperator operator ->
                ListOperators.translate eval ctx operator |> Option.orElseWith (fun () -> OperatorAndUdfTranslator.tryTranslateUdfInvocation eval ctx expr)
            // 1b. Row-level List / Array method or property invocations
            | ListInvocation invocation ->
                match ListTranslator.translateListInvocation eval ctx expr invocation with
                | None when ListTranslator.isCalledOtherwise expr -> OperatorAndUdfTranslator.tryTranslateUdfInvocation eval ctx expr
                | translated -> translated
            // 1b'. Two lists taken as vectors (System.Numerics.Tensors)
            | VectorInvocation invocation -> ListTranslator.translateVectorInvocation eval ctx expr.Type invocation
            // A span method over an array or list (`array.Max()` in C# 14) as Enumerable's.
            | SpanAsEnumerable call -> eval ctx call

            // 1c. JSON operations (System.Text.Json)
            | JsonInvocation invocation -> JsonTranslator.translateJsonInvocation eval ctx invocation

            // 2. Struct Field Access
            | StructFieldAccess(parentExpr, fieldName) ->
                match eval ctx parentExpr with
                | Some parentS -> Some(ScalarExpr.Function(ScalarFunction.StructFieldByName, [ parentS; ScalarExpr.Literal(LiteralValue.String fieldName) ], LogicalType.Unknown))
                | None -> None

            // 2b. A list written out of each row's values (`new[] { x.A, x.B }`, `[ x.A; x.B ]`): ListOf them; none, the
            // empty list of their type.
            | ListLiteral(element, items) ->
                let elementType = (LogicalTypes.tryOfClrType element).Value
                match items with
                | [] -> Some(ScalarExpr.Literal(LiteralValue.EmptyList elementType))
                | _ ->
                    // The values the innermost of the lists hold; a list among the items that is there already (`new[] { x.A, new[] { 1, 2 } }`)
                    // is written out of its values.
                    let rec innermost (t: Type) =
                        match ClrTypeHelper.TryGetEnumerableElementType t with
                        | null -> t
                        | _ when ClrTypeHelper.IsScalarType t -> t
                        | item -> innermost item
                    let rec writtenOut (item: Expression) =
                        // (The item itself where it is no such list: a conversion around it is of its value.)
                        match ExpressionPatterns.unwrap item with
                        | :? ConstantExpression as c when not (isNull c.Value) && not (ClrTypeHelper.IsScalarType c.Type) ->
                            let held = ClrTypeHelper.TryGetEnumerableElementType c.Type
                            let values = [| for v in (c.Value :?> System.Collections.IEnumerable) -> writtenOut (Expression.Constant(v, held)) |]
                            if values.Length = 0 then item else Expression.NewArrayInit(held, values) :> Expression
                        | _ -> item
                    let translated = items |> List.map (writtenOut >> eval ctx)
                    if translated |> List.forall Option.isSome then
                        // The type a column of such lists has (an Arrow list), as ingestion gives it.
                        let listType = LogicalTypes.tryOfClrType (element.MakeArrayType()) |> Option.defaultValue (LogicalType.ListOf elementType)
                        // An item computed of literals (`ts.CompareTo(x.S)`, a choice of -1, 0 and 1) may keep an engine's
                        // literal type, of which no list is made: each is given the element's. Not decimals, whose
                        // scales are their own (widened to the largest after).
                        let typed (item: ScalarExpr) =
                            match item with
                            | ScalarExpr.Column _ | ScalarExpr.Literal _ -> item
                            | _ when ClrTypeHelper.UnwrapCoreType(innermost element) = typeof<decimal> -> item
                            | _ -> ScalarExpr.Cast(item, elementType, false)
                        Some(ScalarExpr.Function(ScalarFunction.ListOf, translated |> List.map (Option.get >> typed), listType))
                    else
                        None

            // 3. Constants and Literals
            | :? ConstantExpression as constExpr ->
                if isNull constExpr.Value then
                    // A null of a known type (`(int?)null`) keeps it.
                    Some(ScalarExpr.Literal(LiteralValue.Null(LogicalTypes.tryOfClrTypeWithEnums constExpr.Type |> Option.defaultValue LogicalTypes.Null)))
                else
                    Some(ScalarExprOps.toLiteral constExpr.Value constExpr.Type)

            // 4a. A member of one of two objects (`(k ?? other).Name`): one of their members. That of none is null.
            | MemberAccess(target, m) when not (isNull target) && (match unwrap target with
                                                                   | :? ConditionalExpression as e -> not (ClrTypeHelper.IsScalarType e.Type) && isNull (ClrTypeHelper.TryGetEnumerableElementType e.Type)
                                                                   | :? BinaryExpression as e when e.NodeType = ExpressionType.Coalesce -> not (ClrTypeHelper.IsScalarType e.Type) && isNull (ClrTypeHelper.TryGetEnumerableElementType e.Type)
                                                                   | _ -> false) ->
                let memberOf (e: Expression) : Expression =
                    match unwrap e with
                    | :? ConstantExpression as c when isNull c.Value -> Expression.Default expr.Type
                    // Built here, of arguments its constructor keeps as they are.
                    | :? NewExpression as built when not (isNull built.Constructor) && (isTupleOrAnonType built.Type || ConstructorMembers.keepsArguments built.Constructor = Some true) ->
                        tryExtractMemberBindings built |> Option.bind (List.tryFind (fun (name, _) -> name = m.Name)) |> Option.map snd |> Option.defaultWith (fun () -> Expression.MakeMemberAccess(built, m))
                    | e -> Expression.MakeMemberAccess(e, m)
                let isNullable (t: Type) = not t.IsValueType || not (isNull (Nullable.GetUnderlyingType t))
                let nothingIn (e: Expression) = match unwrap e with :? ConstantExpression as c -> isNull c.Value | _ -> false
                match unwrap target with
                // A value that cannot be null has no place for the missing one.
                | :? ConditionalExpression as c when isNullable expr.Type || not (nothingIn c.IfTrue || nothingIn c.IfFalse) ->
                    eval ctx (Expression.Condition(c.Test, memberOf c.IfTrue, memberOf c.IfFalse))
                | :? BinaryExpression as b when b.NodeType = ExpressionType.Coalesce && not (nothingIn b.Right) ->
                    eval ctx (Expression.Condition(Expression.Equal(b.Left, Expression.Constant(null, b.Left.Type)), memberOf b.Right, memberOf b.Left))
                | _ -> None

            // 4b. A member of an object a list holds: the field of its struct.
            | ElementObjectMember ctx (target, name) ->
                eval ctx target
                |> Option.map (fun element ->
                    let fieldType = LogicalTypes.tryOfClrType expr.Type |> Option.defaultValue LogicalType.Unknown
                    ScalarExpr.Function(ScalarFunction.StructFieldByName, [ element; ScalarExpr.Literal(LiteralValue.String name) ], fieldType))

            // 4b. What .NET reads of a value and no function of the plan does
            | MemberAccess(target, (:? System.Reflection.PropertyInfo as p)) when
                managedEngine () && not (isNull target)
                && (p.DeclaringType = typeof<Guid> && (p.Name = "Version" || p.Name = "Variant") || p.DeclaringType = typeof<DateTimeOffset> && p.Name = "LocalDateTime")
                ->
                OperatorAndUdfTranslator.tryTranslateUdfInvocation eval ctx (Expression.Call(target, p.GetMethod))

            // 4. Member / Property Access
            | MemberAccess _ as memberExpr -> MemberAccessTranslator.translateMemberAccess eval ctx memberExpr

            // 5. Method Calls (Strings, DateTime, Math, Windows, Reductions, etc.)
            | MethodCall(m, _, _) when OperatorAndUdfTranslator.isUsersMethod m -> OperatorAndUdfTranslator.tryTranslateUdfInvocation eval ctx expr
            // A char's text: the column holds it as text.
            | MethodCall(m, target, args) when
                m.Name = "ToString"
                && (match target, args with
                    | null, [ c ] -> (m.DeclaringType = typeof<char> || m.DeclaringType = typeof<Convert>) && c.Type = typeof<char>
                    | target, [] -> not (isNull target) && target.Type = typeof<char>
                    | _ -> false)
                ->
                eval ctx (if isNull target then args.Head else target)
            // A Guid's text in a standard format (D, N, B, P; "" and null are D).
            | MethodCall(m, target, args) when m.Name = "ToString" && not (isNull target) && target.Type = typeof<Guid> && args.Length <= 2 ->
                let format =
                    match args with
                    | [] -> Some 'D'
                    | format :: _ when format.Type = typeof<string> ->
                        match PartialEvaluator.tryEvaluate format with
                        | Some null -> Some 'D'
                        | Some(:? string as f) when f = "" -> Some 'D'
                        | Some(:? string as f) when f.Length = 1 && "DNBPdnbp".Contains f -> Some(Char.ToUpperInvariant f[0])
                        | _ -> None
                    | _ -> None
                match format, eval ctx target with
                | Some f, Some g -> Some(ScalarExpr.Function(ScalarFunction.GuidText f, [ g ], LogicalTypes.String))
                | _ -> OperatorAndUdfTranslator.tryTranslateUdfInvocation eval ctx expr
            // Guid.CompareTo: -1, 0 or 1 by their order keys.
            | MethodCall(m, target, [ other ]) when m.Name = "CompareTo" && not (isNull target) && target.Type = typeof<Guid> && other.Type = typeof<Guid> ->
                match eval ctx target, eval ctx other with
                | Some a, Some b ->
                    let a, b = ScalarExprOps.guidOrderKey a, ScalarExprOps.guidOrderKey b
                    let number (n: int) = ScalarExpr.Literal(LiteralValue.Int32 n)
                    Some(ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Gt, a, b), number 1, ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Lt, a, b), number -1, number 0)))
                | _ -> OperatorAndUdfTranslator.tryTranslateUdfInvocation eval ctx expr
            | MethodCall(m, target, args) ->
                match WindowAndMethodTranslator.translateMethodCall eval ctx m target args with
                | Some s -> Some s
                | None ->
                    // A method that means an expression known here, as that expression.
                    match BclAliases.tryRewrite m target args |> Option.bind (eval ctx) with
                    | Some s -> Some s
                    | None -> OperatorAndUdfTranslator.tryTranslateUdfInvocation eval ctx expr

            // 5a. A date or time from its parts
            | :? NewExpression as construction when Kaminari.Sazanami.Marshalling.ClrTypeHelper.IsTemporalType construction.Type && (managedEngine () || not (TemporalConstruction.losesPart construction)) ->
                TemporalConstruction.translateConstruction eval ctx construction

            // 5a'. new string(c, n): n characters c, null where .NET throws (n < 0). A pad of n placeholders, each replaced by c.
            | :? NewExpression as construction when
                construction.Type = typeof<string>
                && construction.Arguments.Count = 2
                && construction.Arguments.[0].Type = typeof<char>
                && construction.Arguments.[1].Type = typeof<int>
                ->
                match eval ctx construction.Arguments.[0], eval ctx construction.Arguments.[1] with
                | Some c, Some n ->
                    let width = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.GtEq, n, ScalarExpr.Literal(LiteralValue.Int32 0)), n, ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int32))
                    // The empty text of each row's char (as many rows as the char has, also where it is a column).
                    let empty = ScalarExpr.Function(ScalarFunction.Slice, [ c; ScalarExpr.Literal(LiteralValue.Int64 0L); ScalarExpr.Literal(LiteralValue.Int64 0L) ], LogicalTypes.String)
                    let pad = ScalarExpr.Function(ScalarFunction.PadStart, [ empty; width; ScalarExpr.Literal(LiteralValue.String "x") ], LogicalTypes.String)
                    Some(ScalarExpr.Function(ScalarFunction.ReplaceAll, [ pad; ScalarExpr.Literal(LiteralValue.String "x"); c; ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.String))
                | _ -> None

            // 5a''. Another value made by a constructor: a text of characters, a decimal, a Guid
            | :? NewExpression as construction when ScopeNavigation.isValueConstruction construction -> ValueConstruction.translate eval ctx construction

            // 5b. Delegate Invocations (e.g. myFunc(x.A, x.B))
            | :? InvocationExpression -> OperatorAndUdfTranslator.tryTranslateUdfInvocation eval ctx expr

            // 6. Binary operations
            | Binary(op, left, right) -> OperatorAndUdfTranslator.translateBinaryExpr eval ctx op left right expr.Type

            // 7. Unary operations
            | Unary(op, operand) -> OperatorAndUdfTranslator.translateUnaryExpr eval ctx op operand expr.Type

            // 8. Conditional Expression (Ternary: cond ? ifTrue : ifFalse)
            // C# evaluates only the branch the test selects: a UDF in a branch runs only where it is selected.
            | :? ConditionalExpression as cond ->
                let testOpt = eval ctx cond.Test
                let branch (guard: ScalarExpr -> ScalarExpr) (e: Expression) =
                    match testOpt with
                    | Some testS -> OperatorAndUdfTranslator.withUdfGuard ctx (guard testS) (fun () -> eval ctx e)
                    | None -> eval ctx e
                match testOpt, branch id cond.IfTrue, branch (fun t -> ScalarExpr.Unary(UnaryOp.Not, t)) cond.IfFalse with
                | Some testS, Some trueS, Some falseS -> Some(ScalarExpr.Conditional(testS, trueS, falseS))
                | _ -> None

            // 9. Parameter mapping: delegate physical column resolution directly to TranslationContext
            | :? ParameterExpression as p ->
                if not (isNull p.Name) && p.Name.StartsWith "__key_col_" then
                    Some(ScalarExpr.Column(p.Name.Substring 10))
                else
                    ctx.TryResolveParameter p.Name

            | _ -> None
        with
        | :? InvalidQueryArgumentException -> reraise ()
        | _ -> None


