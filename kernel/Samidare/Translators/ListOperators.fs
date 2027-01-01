namespace Kaminari.Samidare

open System
open System.Linq.Expressions
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Marshalling

/// LINQ's operators over a list of the row's that go by keys (orders, sets, joins, groups), those that give lists of lists, and String.Join, for a backend that
/// calls nothing back: written in the functions of lists there are. Each makes an entry of every item first, a struct of the item and its keys, so that a list is
/// written once however often it is read (`once`), and what reads the row does so there.
module internal ListOperators =

    /// The fields of a list's group by a key: the key, and its items.
    [<Literal>]
    let private GroupKey = "Key"

    [<Literal>]
    let private GroupItems = "Items"

    // An entry: an item, its key and its number.
    [<Literal>]
    let private Item = "item"

    [<Literal>]
    let private Key = "key"

    [<Literal>]
    let private Number = "number"

    let private listed (fn: ScalarFunction) (args: ScalarExpr list) = ScalarExpr.Function(fn, args, LogicalTypes.ListOfUnknown)
    let private int64 (n: int64) = ScalarExpr.Literal(LiteralValue.Int64 n)
    let private noNumber = ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Int64)

    /// What a body reads: an item of its list, or a field of it.
    let private it = ScalarExpr.Column ""
    let private fieldOf (name: string) (whole: ScalarExpr) = ScalarExpr.Function(ScalarFunction.StructFieldByName, [ whole; ScalarExpr.Literal(LiteralValue.String name) ], LogicalType.Unknown)
    let private part (name: string) = fieldOf name it
    let private once = ScalarExprOps.once
    let private record (fields: (string * ScalarExpr) list) = ScalarExpr.Function(ScalarFunction.AsStruct, [ for name, value in fields -> ScalarExpr.Alias(value, name) ], LogicalType.Unknown)
    let private each (body: ScalarExpr) (list: ScalarExpr) = listed ScalarFunction.ListEval [ list; body ]
    let private where (test: ScalarExpr) (list: ScalarExpr) = listed ScalarFunction.ListFilter [ list; test ]
    let private zip (shortest: bool) (lists: (string * ScalarExpr) list) = listed (ScalarFunction.ListZip shortest) [ for name, list in lists -> ScalarExpr.Alias(list, name) ]
    let private numbers (list: ScalarExpr) = listed ScalarFunction.ListNumbers [ list ]
    let private none (list: ScalarExpr) = listed ScalarFunction.ListHead [ list; int64 0L ]
    let private isNull' (value: ScalarExpr) = ScalarExpr.Unary(UnaryOp.IsNull, value)
    let private isThere (value: ScalarExpr) = ScalarExpr.Unary(UnaryOp.IsNotNull, value)

    /// The list, or none where `test` is true.
    let private nullWhere (test: ScalarExpr) (list: ScalarExpr) = listed ScalarFunction.ListHead [ list; ScalarExpr.Conditional(test, noNumber, int64 Int64.MaxValue) ]

    /// Entries in the order of one of their keys, equal ones as they are (with `descending` too).
    let private orderedBy (key: string, descending: bool) (entries: ScalarExpr) =
        let number = if descending then ScalarExpr.Binary(BinaryOp.Subtract, int64 0L, part Number) else part Number
        once entries (zip true [ "entry", it; Number, numbers it ])
        |> each (record [ Key, fieldOf key (part "entry"); Number, number; "entry", part "entry" ])
        |> fun keyed -> listed ScalarFunction.ListSort [ keyed; ScalarExpr.Literal(LiteralValue.Bool descending) ]
        |> each (part "entry")

    /// The entries whose key none before has.
    let private firstOfEach (entries: ScalarExpr) = once entries (listed ScalarFunction.ListUniqueBy [ it; each (part Key) it ])

    /// The entries of each key.
    let private byKey (entries: ScalarExpr) = once entries (listed ScalarFunction.ListGroupBy [ it; each (part Key) it ])

    /// The number of an entry that came from the second of two lists is null.
    let private ofFirst = isThere (part Number)

    /// Of each item of a first list: the item (`item`), its number, and the items of the second whose key is the same (`others`), in their order. Both are lists of
    /// entries (`first` and `second` of a struct); a null key has none.
    let private matched (first: ScalarExpr) (second: ScalarExpr) =
        let mine, others = part "first", part "second"
        // (What the other list's entries lack is null, of its type: what a list without items has beside another.)
        let entries (own: ScalarExpr) (item: ScalarExpr) (number: ScalarExpr) (other: ScalarExpr) = zip false [ Key, each (part Key) own; Item, item; Number, number; "other", other ]
        let both =
            listed ScalarFunction.ListConcat
                [ entries mine (each (part Item) mine) (numbers mine) (none (each (part Item) others))
                  entries others (none (each (part Item) mine)) (none (numbers mine)) (each (part Item) others) ]
        let group =
            once
                (record [ "mine", where ofFirst it; "others", each (part "other") (where (isNull' (part Number)) it) ])
                (each (record [ Number, part Number; Item, part Item; "others", fieldOf "others" (ScalarExpr.Column(ScalarExprOps.elementName 1)) ]) (part "mine"))
        let pairs = listed ScalarFunction.ListFlatten [ each group (byKey both) ]
        once
            (record [ "first", first; "second", where (isThere (part Key)) second ])
            (nullWhere (ScalarExpr.Binary(BinaryOp.Or, isNull' mine, isNull' others)) (listed ScalarFunction.ListSort [ pairs; ScalarExpr.Literal(LiteralValue.Bool false) ]))

    /// An operator, the list it is of, and what else it is given.
    type internal ListOperator =
        /// The keys, the first first, each with whether the greatest comes first.
        | Ordered of source: Expression * keys: (LambdaExpression * bool) list
        | Joined of source: Expression * separator: Expression
        | Called of name: string * returned: Type * source: Expression * arguments: Expression list

    /// What is left of a join's arguments: what its rows are made by, or nothing (tuples). Not a comparer.
    let private (|Result|_|) (arguments: Expression list) : LambdaExpression option option =
        match arguments with
        | [] -> Some None
        | [ AsLambda result ] -> Some(Some result)
        | _ -> None

    let private isOperator (name: string) =
        match name with
        | "DistinctBy" | "UnionBy" | "ExceptBy" | "IntersectBy" | "ToHashSet" | "SelectMany" | "Join" | "LeftJoin" | "RightJoin" | "GroupJoin" | "GroupBy" | "Chunk" | "ToDictionary" -> true
        | _ -> false

    /// Whether .NET tells values of a type apart by what they hold: single values, tuples, anonymous objects and records of them.
    let rec private isToldByValue (t: Type) =
        let t = ClrTypeHelper.UnwrapCoreType t
        ClrTypeHelper.IsScalarType t
        || (ClrTypeHelper.IsTupleOrAnonymousType t || not (isNull (t.GetMethod "<Clone>$")))
           && (let members = ClrTypeHelper.GetModelProperties t |> Array.map _.PropertyType
               (if members.Length = 0 then t.GetGenericArguments() else members) |> Array.forall isToldByValue)

    let (|ListOperator|_|) (expr: Expression) : ListOperator option =
        // (A comparer that is none is the default one.)
        let given (arguments: Expression list) =
            match List.tryLast arguments with
            | Some last when last.Type.Name.Contains "Comparer" && last.Type.IsInterface && isNullConstantExpr last -> List.take (arguments.Length - 1) arguments
            | _ -> arguments
        let itself (source: Expression) =
            let item = Expression.Parameter(ClrTypeHelper.TryGetEnumerableElementType source.Type, "item")
            Expression.Lambda(item, item)
        let rec ordered (e: Expression) (behind: (LambdaExpression * bool) list) =
            match e with
            | MethodCall(m, null, source :: arguments) when m.DeclaringType = typeof<System.Linq.Enumerable> && isListContainer source.Type ->
                match m.Name, given arguments with
                | ("ThenBy" | "ThenByDescending"), [ AsLambda key ] -> ordered source ((key, (m.Name = "ThenByDescending")) :: behind)
                | ("OrderBy" | "OrderByDescending"), [ AsLambda key ] -> Some(Ordered(source, (key, (m.Name = "OrderByDescending")) :: behind))
                | ("Order" | "OrderDescending"), [] -> Some(Ordered(source, (itself source, (m.Name = "OrderDescending")) :: behind))
                | _ -> None
            | _ -> None
        match expr with
        | _ when not (managedEngine ()) -> None
        | MethodCall(m, null, [ separator; source ]) when m.DeclaringType = typeof<string> && m.Name = "Join" && isListContainer source.Type && source.NodeType <> ExpressionType.NewArrayInit ->
            Some(Joined(source, separator))
        | MethodCall(m, null, source :: arguments) when m.DeclaringType = typeof<System.Linq.Enumerable> && isListContainer source.Type ->
            if isOperator m.Name then Some(Called(m.Name, m.ReturnType, source, given arguments))
            // Objects made of the items, which .NET takes as all different, have no first of equal ones.
            elif m.Name = "Distinct" && source.NodeType = ExpressionType.Call && not (isToldByValue (ClrTypeHelper.TryGetEnumerableElementType source.Type)) then Some(Called(m.Name, m.ReturnType, source, arguments))
            else ordered expr []
        | _ -> None

    let isGroup (t: Type) = t.IsGenericType && t.GetGenericTypeDefinition() = typedefof<System.Linq.IGrouping<_, _>>

    /// Of a list's group by a key, as a lambda over the groups reads it (`groups.Select(g => g.Key + g.Sum())`): its key, or itself, the list of its items.
    let (|GroupPart|_|) (ctx: TranslationContext) (expr: Expression) : ScalarExpr option =
        let partOf (group: ParameterExpression) (name: string) =
            match ctx with
            | TranslationContext.ListElement _ | TranslationContext.Fold _ when isGroup group.Type && managedEngine () -> ctx.TryResolveParameter group.Name |> Option.map (fieldOf name)
            | _ -> None
        match expr with
        | :? ParameterExpression as group -> partOf group GroupItems
        | :? MemberExpression as m when m.Member.Name = "Key" ->
            match m.Expression with
            | :? ParameterExpression as group -> partOf group GroupKey
            | _ -> None
        | _ -> None

    let translate (eval: ScalarExprEvaluator) (ctx: TranslationContext) (operator: ListOperator) : ScalarExpr option =
        let listOf = listOrWritten eval ctx
        let told (value: ScalarExpr option) = value |> Option.filter (LogicalPlanOps.subqueryReadsElement >> not)
        let ofItem (lam: LambdaExpression) = if lam.Parameters.Count = 1 then eval (TranslationContext.ListElement(lam.Parameters.[0].Name, ctx)) lam.Body |> told else None
        let reading (parts: ScalarExpr list) (lam: LambdaExpression) = TranslationContext.Fold([ for parameter, part in Seq.zip lam.Parameters parts -> parameter.Name, part ], ctx)
        let ofParts (parts: ScalarExpr list) (lam: LambdaExpression) = if lam.Parameters.Count = parts.Length then eval (reading parts lam) lam.Body |> told else None
        // A lambda beside another that lies around it: with names no other has.
        let renamed (lam: LambdaExpression) =
            let fresh = [| for p in lam.Parameters -> Expression.Parameter(p.Type, p.Name + "<" + Guid.NewGuid().ToString "N" + ">") |]
            let visitor =
                { new ExpressionVisitor() with
                    override _.VisitParameter(node: ParameterExpression) =
                        match lam.Parameters.IndexOf node with
                        | -1 -> node :> Expression
                        | i -> fresh.[i] :> Expression }
            Expression.Lambda(visitor.Visit lam.Body, fresh)
        // A key that is compared with those of another list: in the one type both are held in, of an enum its number.
        let matching (lam: LambdaExpression) =
            let core = ClrTypeHelper.UnwrapCoreType lam.ReturnType
            let key =
                if not core.IsEnum then lam
                else
                    let number = Enum.GetUnderlyingType core
                    Expression.Lambda(Expression.Convert(lam.Body, (if core = lam.ReturnType then number else typedefof<Nullable<_>>.MakeGenericType number)), lam.Parameters)
            if not (isToldByValue lam.ReturnType) then None
            else
                ofItem key
                |> Option.map (fun value -> match heldAs key.ReturnType with Some held -> ScalarExpr.Cast(value, held, true) | None -> value)
        let keyed (key: ScalarExpr) = record [ Key, key; Item, it ]
        let entriesBy (key: LambdaExpression) (source: Expression) = Option.map2 (keyed >> each) (if isToldByValue key.ReturnType then ofItem key else None) (listOf source)
        let matchedBy (key: LambdaExpression) (source: Expression) = Option.map2 (keyed >> each) (matching key) (listOf source)
        let itemOf (list: Expression) = ClrTypeHelper.TryGetEnumerableElementType list.Type

        // What `result` makes of an item of each of two lists; of those of one a null where it has none for the other's (`padded`).
        let joined (first: Expression, firstKey: LambdaExpression) (second: Expression, secondKey: LambdaExpression) (padded: bool) (result: LambdaExpression option) (isSwapped: bool) =
            let missing =
                let t = itemOf second
                let struct (_, optional) = ClrTypeHelper.GetOptionalInfo t
                if not padded || NullSemantics.isNullableClrType t || optional <> OptionalKind.None then Some id
                elif ClrTypeHelper.IsScalarType t && not t.IsEnum then
                    eval ctx (Expression.Constant(Activator.CreateInstance t, t)) |> Option.map (fun value -> fun item -> ScalarExpr.Coalesce [ item; value ])
                else None
            let made =
                match result with
                | None ->
                    let own, other = fieldOf Item (ScalarExpr.Column(ScalarExprOps.elementName 1)), it
                    Some(record (if isSwapped then [ "Item1", other; "Item2", own ] else [ "Item1", own; "Item2", other ]))
                | Some lam ->
                    let lam = renamed lam
                    let own, other = if isSwapped then lam.Parameters.[1], lam.Parameters.[0] else lam.Parameters.[0], lam.Parameters.[1]
                    eval (TranslationContext.ListElement(other.Name, TranslationContext.Fold([ own.Name, part Item ], ctx))) lam.Body |> told
            match matchedBy firstKey first, matchedBy secondKey second, missing, made with
            | Some first, Some second, Some missing, Some made ->
                let others =
                    if padded then each (missing (part "other")) (zip false [ "other", part "others"; "one", listed ScalarFunction.ListOf [ ScalarExpr.Literal(LiteralValue.Bool true) ] ])
                    else part "others"
                Some(listed ScalarFunction.ListFlatten [ matched first second |> each (each made others) ])
            | _ -> None

        // The lists a function gives one behind another; where one is null, .NET has no answer.
        let flat (lists: ScalarExpr) = once lists (nullWhere (ScalarExpr.Function(ScalarFunction.ListAny, [ it; isNull' it ], LogicalTypes.Boolean)) (listed ScalarFunction.ListFlatten [ it ]))

        let groups (entries: ScalarExpr) =
            let first = ScalarExpr.Function(ScalarFunction.ListGet, [ it; int64 0L ], LogicalType.Unknown)
            byKey entries |> each (record [ GroupKey, fieldOf Key first; GroupItems, each (part Item) it ])

        match operator with
        | Joined(source, separator) ->
            let core = ClrTypeHelper.UnwrapCoreType(itemOf source)
            let texts =
                if core = typeof<string> || core = typeof<char> then listOf source
                elif not (ClrTypeHelper.IsScalarType core) then None
                else
                    let item = Expression.Parameter(itemOf source, "item")
                    let text = Expression.Call((if item.Type = core then item :> Expression else Expression.Convert(item, core)), core.GetMethod("ToString", Type.EmptyTypes))
                    Option.map2 each (ofItem (Expression.Lambda(text, item))) (listOf source)
            let between =
                match PartialEvaluator.tryEvaluate separator with
                | Some null -> Some(ScalarExpr.Literal(LiteralValue.String ""))
                | Some value -> Some(ScalarExpr.Literal(LiteralValue.String(string value)))
                | None -> eval ctx separator |> Option.map (fun text -> if separator.Type = typeof<char> then text else ScalarExpr.Coalesce [ text; ScalarExpr.Literal(LiteralValue.String "") ])
            Option.map2 (fun texts between -> ScalarExpr.Function(ScalarFunction.ListJoin false, [ texts; between ], LogicalTypes.String)) texts between

        | Ordered(source, keys) ->
            // By the order of .NET's comparers: NaN before the numbers, an enum by its values.
            let orderOf (lam: LambdaExpression) =
                if not (ClrTypeHelper.IsScalarType lam.ReturnType) then None
                else
                    ofItem lam
                    |> Option.map (fun key ->
                        match ScalarExprOps.tryEnumMapping (ClrTypeHelper.UnwrapCoreType lam.ReturnType) with
                        | Some mapping -> ScalarExpr.EnumConvert(EnumConversion.Ordered, key, mapping)
                        | None -> (NaNSemantics.sortOrders lam.ReturnType { Expr = key; Descending = false; NullsLast = false }).Head.Expr)
            let orders = keys |> List.map (fst >> orderOf)
            match listOf source, orders with
            | None, _ -> None
            | _ when orders |> List.exists Option.isNone -> None
            // The items in their own order.
            | Some list, [ Some(ScalarExpr.Column "") ] -> Some(listed ScalarFunction.ListSort [ list; ScalarExpr.Literal(LiteralValue.Bool(snd keys.Head)) ])
            | Some list, _ ->
                let names = [ for i in 1 .. keys.Length -> "key" + string i ]
                let entries = list |> each (record ((Item, it) :: List.map2 (fun name order -> name, Option.get order) names orders))
                // The last key first: each order keeps equals as the one before left them.
                List.foldBack orderedBy (List.map2 (fun name (_, descending) -> name, descending) names keys) entries |> each (part Item) |> Some

        | Called("DistinctBy", _, source, [ AsLambda key ]) -> entriesBy key source |> Option.map (firstOfEach >> each (part Item))
        | Called("UnionBy", _, source, [ second; AsLambda key ]) when isToldByValue key.ReturnType ->
            match listOf source, listOf second, ofItem key with
            | Some first, Some second, Some key -> Some(listed ScalarFunction.ListConcat [ first; second ] |> each (keyed key) |> firstOfEach |> each (part Item))
            | _ -> None
        | Called(("ExceptBy" | "IntersectBy") as name, _, source, [ second; AsLambda key ]) ->
            match captured second with
            // Keys the query has captured: looked up in the collection, no list of each row's.
            | Some(t, keys) ->
                let looked = Expression.Parameter(t, "key")
                let held = Expression.Call(typeof<System.Linq.Enumerable>, "Contains", [| t |], Expression.Constant(keys, typedefof<System.Collections.Generic.IEnumerable<_>>.MakeGenericType t), looked)
                let test = Expression.Lambda((if name = "IntersectBy" then held :> Expression else Expression.Not held), looked)
                Option.map2 (fun entries test -> entries |> where test |> firstOfEach |> each (part Item)) (entriesBy key source) (ofParts [ part Key ] test)
            | None ->
                let itself = let k = Expression.Parameter(itemOf second, "key") in Expression.Lambda(k, k)
                let keysOfSecond = Option.map2 (fun key list -> each key list) (matching itself) (listOf second)
                match matchedBy key source, keysOfSecond with
                | Some first, Some keys ->
                    // Behind the keys of the second, an entry whose key none before has is of none of them.
                    let without (others: ScalarExpr) (own: ScalarExpr) = listed ScalarFunction.ListConcat [ others; own ] |> firstOfEach |> where ofFirst
                    let mine, keys = part "first", part "second"
                    let own = zip true [ Key, each (part Key) mine; Item, each (part Item) mine; Number, numbers mine ]
                    let others = zip false [ Key, keys; Item, none (each (part Item) mine); Number, none (numbers mine) ]
                    let kept =
                        if name = "ExceptBy" then without others own
                        // Those that are not among the others: each once, but for the ones that are.
                        else
                            let rest = part "rest" |> each (record [ Key, part Key; Item, part Item; Number, noNumber ])
                            once (record [ "own", firstOfEach own; "rest", without others own ]) (without rest (part "own"))
                    once (record [ "first", first; "second", keysOfSecond.Value ]) (nullWhere (ScalarExpr.Binary(BinaryOp.Or, isNull' mine, isNull' keys)) kept)
                    |> each (part Item)
                    |> Some
                | _ -> None
        | Called("ToHashSet", _, source, []) when isToldByValue (itemOf source) -> listOf source |> Option.map (fun list -> listed ScalarFunction.ListUnique [ list ])

        | Called("SelectMany", _, source, AsLambda of' :: result) when result.Length < 2 ->
            let own = renamed of'
            // With the item's number, or the item alone.
            let around, items =
                if own.Parameters.Count = 2 then
                    let index = ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Subtract, part Number, int64 1L), LogicalTypes.Int32, false)
                    reading [ part Item; index ] own, listOf source |> Option.map (fun list -> once list (zip true [ Item, it; Number, numbers it ]))
                else TranslationContext.ListElement(own.Parameters.[0].Name, ctx), listOf source
            let lists = if isListContainer own.Body.Type then listOrWritten eval around own.Body |> told else None
            match result with
            | [] -> Option.map2 (fun lists items -> items |> each lists |> flat) lists items
            | [ AsLambda result ] ->
                let result = renamed result
                let visitor =
                    { new ExpressionVisitor() with
                        override _.VisitParameter(node: ParameterExpression) = if obj.ReferenceEquals(node, result.Parameters.[0]) then own.Parameters.[0] :> Expression else node :> Expression }
                let made = eval (TranslationContext.ListElement(result.Parameters.[1].Name, around)) (visitor.Visit result.Body) |> told
                match lists, items, made with
                | Some lists, Some items, Some made -> Some(items |> each (each made lists) |> flat)
                | _ -> None
            | _ -> None

        | Called("Join", _, outer, inner :: AsLambda outerKey :: AsLambda innerKey :: Result result) -> joined (outer, outerKey) (inner, innerKey) false result false
        | Called("LeftJoin", _, outer, inner :: AsLambda outerKey :: AsLambda innerKey :: Result result) -> joined (outer, outerKey) (inner, innerKey) true result false
        | Called("RightJoin", _, outer, inner :: AsLambda outerKey :: AsLambda innerKey :: Result result) -> joined (inner, innerKey) (outer, outerKey) true result true
        | Called("GroupJoin", _, outer, inner :: AsLambda outerKey :: AsLambda innerKey :: Result result) ->
            let made =
                match result with
                | Some result -> ofParts [ part Item; part "others" ] result
                | None -> Some(record [ GroupKey, part Item; GroupItems, part "others" ])
            match matchedBy outerKey outer, matchedBy innerKey inner, made with
            | Some first, Some second, Some made -> Some(matched first second |> each made)
            | _ -> None

        | Called("GroupBy", _, source, AsLambda key :: rest) when isToldByValue key.ReturnType ->
            let element, result =
                match rest with
                | [] -> Some it, None
                | [ AsLambda one ] when one.Parameters.Count = 1 -> ofItem one, None
                | [ AsLambda one ] -> Some it, Some one
                | [ AsLambda one; AsLambda result ] when one.Parameters.Count = 1 -> ofItem one, Some result
                | _ -> None, None
            match listOf source, ofItem key, element with
            | Some list, Some key, Some element ->
                let groups = list |> each (record [ Key, key; Item, element ]) |> groups
                match result with
                | None -> Some groups
                | Some result -> ofParts [ part GroupKey; part GroupItems ] result |> Option.map (fun made -> groups |> each made)
            | _ -> None

        | Called("Chunk", _, source, [ size ]) ->
            match listOf source, eval ctx size with
            | Some list, Some size ->
                let size = ScalarExpr.Cast(size, LogicalTypes.Int64, false)
                let isSize = ScalarExpr.Binary(BinaryOp.Gt, size, int64 0L)
                let place = ScalarExpr.Binary(BinaryOp.Subtract, part Number, int64 1L)
                let chunk = ScalarExpr.Binary(BinaryOp.TruncatedDivide, place, ScalarExprOps.elementsFromWithin (ScalarExpr.Conditional(isSize, size, int64 1L)))
                once list (zip true [ Item, it; Number, numbers it ])
                |> each (record [ Key, chunk; Item, part Item ])
                |> byKey
                |> each (each (part Item) it)
                |> nullWhere (ScalarExpr.Unary(UnaryOp.Not, ScalarExpr.Coalesce [ isSize; ScalarExpr.Literal(LiteralValue.Bool false) ]))
                |> Some
            | _ -> None

        | Called("ToDictionary", returned, source, AsLambda key :: rest) when ClrTypeHelper.IsScalarType key.ReturnType ->
            let value = match rest with [] -> Some(it, itemOf source) | [ AsLambda value ] -> ofItem value |> Option.map (fun v -> v, value.ReturnType) | _ -> None
            match listOf source, ofItem key, value, LogicalTypes.tryOfClrType returned with
            | Some list, Some key', Some(value, valueType), Some(LogicalType.Arrow(:? Apache.Arrow.Types.MapType) as map) ->
                let held (t: Type) (value: ScalarExpr) = match heldAs t with Some held -> ScalarExpr.Cast(value, held, true) | None -> value
                // .NET throws for a null key, and for one that comes twice: no dictionary.
                let keys = each (part Key) it
                let count (list: ScalarExpr) = ScalarExpr.Function(ScalarFunction.ListLen, [ list ], LogicalTypes.UInt32)
                let isNone =
                    ScalarExpr.Binary(
                        BinaryOp.Or,
                        ScalarExpr.Function(ScalarFunction.ListAny, [ it; isNull' (part Key) ], LogicalTypes.Boolean),
                        ScalarExpr.Binary(BinaryOp.NotEq, count (listed ScalarFunction.ListUnique [ keys ]), count keys))
                let entries = once (list |> each (record [ Key, held key.ReturnType key'; "value", held valueType value ])) (nullWhere isNone it)
                Some(ScalarExpr.Function(ScalarFunction.MapOfEntries, [ entries; ScalarExprOps.unguarded ], map))
            | _ -> None
        | Called _ -> None
