namespace Kaminari.Samidare

open System
open System.Linq.Expressions
open System.Reflection
open Kaminari.Sazanami.Marshalling

[<AutoOpen>]
module internal ExceptionPatterns =
    /// Failures of Convert.ToXxx / Enum conversions on an evaluated argument value. Translators treat these
    /// (and only these) as "this value cannot be used natively"; anything else is a bug and must surface.
    let (|ConversionFailure|_|) (e: exn) =
        match e with
        | :? FormatException
        | :? InvalidCastException
        | :? OverflowException -> Some()
        | _ -> None

/// A LINQ method argument whose value the method does not accept (e.g. an undefined enum member).
/// Translation never treats it as "untranslatable": it reaches the caller instead of falling back
/// to client evaluation or being replaced by a default.
type internal InvalidQueryArgumentException(paramName: string, message: string) =
    inherit ArgumentOutOfRangeException(paramName, message)

[<AutoOpen>]
module internal OptionComputationExpression =
    type OptionBuilder() =
        member inline _.Bind(m: 'T option, [<InlineIfLambda>] f: 'T -> 'U option) : 'U option = Option.bind f m
        member inline _.Return(x: 'T) : 'T option = Some x
        member inline _.ReturnFrom(m: 'T option) : 'T option = m
        member inline _.Zero() : unit option = Some()

        member inline _.Combine(a: unit option, b: 'T option) : 'T option =
            match a with
            | Some() -> b
            | None -> None

        member inline _.Delay([<InlineIfLambda>] f: unit -> 'T option) : 'T option = f ()

    let option = OptionBuilder()

    let inline guard (cond: bool) : unit option = if cond then Some() else None

[<AutoOpen>]
module internal ExpressionPatterns =

    /// Active pattern for MethodCallExpression
    let (|MethodCall|_|) (expr: Expression) =
        match expr with
        | :? MethodCallExpression as m -> Some(m.Method, m.Object, m.Arguments |> Seq.toList)
        | _ -> None

    /// Active pattern for LambdaExpression
    let (|Lambda|_|) (expr: Expression) =
        match expr with
        | :? LambdaExpression as l -> Some(l.Parameters |> Seq.toList, l.Body)
        | _ -> None

    /// Active pattern for UnaryExpression
    let (|Unary|_|) (expr: Expression) =
        match expr with
        | :? UnaryExpression as u -> Some(u.NodeType, u.Operand)
        | _ -> None

    /// Active pattern for BinaryExpression
    let (|Binary|_|) (expr: Expression) =
        match expr with
        | :? BinaryExpression as b -> Some(b.NodeType, b.Left, b.Right)
        | _ -> None

    /// Active pattern for MemberExpression
    let (|MemberAccess|_|) (expr: Expression) =
        match expr with
        | :? MemberExpression as m -> Some(m.Expression, m.Member)
        | _ -> None

    /// Active pattern for ConstantExpression
    let (|Constant|_|) (expr: Expression) =
        match expr with
        | :? ConstantExpression as c -> Some(c.Value, c.Type)
        | _ -> None

    /// Total Active pattern to strip quotation wrappers added by LINQ provider expression tree building
    let rec (|StripQuotes|) (expr: Expression) =
        match expr with
        | Unary(ExpressionType.Quote, operand) -> (|StripQuotes|) operand
        | _ -> expr

    /// Active pattern to recursively unwrap Quotations, Converts, and other Unary wrappers
    /// to cleanly extract an underlying LambdaExpression
    let rec (|CleanLambda|_|) (expr: Expression) : LambdaExpression option =
        match expr with
        | null -> None
        | :? LambdaExpression as l -> Some l
        | Unary(ExpressionType.Quote, inner)
        | Unary(ExpressionType.Convert, inner)
        | Unary(ExpressionType.ConvertChecked, inner) -> (|CleanLambda|_|) inner
        | _ -> None

    /// A lambda over the element alone, without its position (the overloads of Select and Where that also take an index).
    let (|ElementLambda|_|) (e: Expression) =
        match e with
        | CleanLambda lam when lam.Parameters.Count = 1 -> Some lam
        | _ -> None

    /// The member `name` of `e`, spelled as it is: `Expression.PropertyOrField` looks names up ignoring case, and fails on a
    /// row whose members differ in case alone (`new { x.K, k }`). One that differs in case alone is the fallback.
    let internal memberNamed (e: Expression) (name: string) : MemberExpression =
        let flags = BindingFlags.Public ||| BindingFlags.Instance ||| BindingFlags.FlattenHierarchy
        match e.Type.GetProperty(name, flags) with
        | null ->
            match e.Type.GetField(name, flags) with
            | null -> Expression.PropertyOrField(e, name)
            | field -> Expression.Field(e, field)
        | property -> Expression.Property(e, property)

    /// Whether a conversion gives another value than its operand (`(int)x.Price`, `(int)x.Kind`, `(long)x.Id`), where one to
    /// a nullable, a base type or an interface, or a boxing, only names it by another type.
    let internal changesValue (conversion: UnaryExpression) : bool =
        let source, target = ClrTypeHelper.UnwrapCoreType conversion.Operand.Type, ClrTypeHelper.UnwrapCoreType conversion.Type
        source <> target && source.IsValueType && target.IsValueType || Kaminari.Samidare.IR.HeldValue.isRead conversion.Operand conversion.Type

    /// The expression without the quotes and the conversions around it that leave its value as it is.
    /// `Some x` of an F# option of a class (a record): at run time the object itself, as None is a null.
    let internal isFSharpSomeOfObject (call: MethodCallExpression) =
        call.Method.Name = "Some"
        && isNull call.Object
        && call.Arguments.Count = 1
        && call.Type.IsGenericType
        && call.Type.GetGenericTypeDefinition() = typedefof<option<_>>
        && not call.Arguments.[0].Type.IsValueType
        && not (Kaminari.Sazanami.Marshalling.ClrTypeHelper.IsScalarType call.Arguments.[0].Type)
        // An option of an option is not the object: its Some None is no None.
        && (match Kaminari.Sazanami.Marshalling.ClrTypeHelper.GetOptionalInfo call.Arguments.[0].Type with
            | struct (_, kind) -> kind = Kaminari.Sazanami.Marshalling.OptionalKind.None)

    let rec internal unwrap (expr: Expression) : Expression =
        match expr with
        | null -> null
        | :? UnaryExpression as u when u.NodeType = ExpressionType.Quote -> unwrap u.Operand
        | :? UnaryExpression as u when (u.NodeType = ExpressionType.Convert || u.NodeType = ExpressionType.ConvertChecked) && not (changesValue u) -> unwrap u.Operand
        // F#'s `Some x` of an object: the object, whose None is a null.
        | :? MethodCallExpression as some when isFSharpSomeOfObject some -> unwrap some.Arguments.[0]
        // The same evaluated before (a `Some { V = 0 }` of constants): its object.
        | :? ConstantExpression as c when
            not (isNull c.Value)
            && c.Type.IsGenericType
            && c.Type.GetGenericTypeDefinition() = typedefof<option<_>>
            && (let inner = c.Type.GetGenericArguments().[0]
                not inner.IsValueType && not (Kaminari.Sazanami.Marshalling.ClrTypeHelper.IsScalarType inner)
                && (match Kaminari.Sazanami.Marshalling.ClrTypeHelper.GetOptionalInfo inner with
                    | struct (_, kind) -> kind = Kaminari.Sazanami.Marshalling.OptionalKind.None))
            ->
            Expression.Constant(c.Type.GetProperty("Value").GetValue c.Value, c.Type.GetGenericArguments().[0]) :> Expression
        | other -> other

    /// Checks if an expression represents a null literal (or wrapped null constant).
    let rec internal isNullConstantExpr (e: Expression) : bool =
        match unwrap e with
        | null -> true
        | Unary((ExpressionType.Convert | ExpressionType.ConvertChecked), inner) -> isNullConstantExpr inner
        | :? ConstantExpression as c -> isNull c.Value
        | _ -> false

    let (|ArrayIndexOp|_|) (expr: Expression) : (Expression * Expression) option =
        match expr with
        | :? BinaryExpression as bin when bin.NodeType = ExpressionType.ArrayIndex -> Some(bin.Left, bin.Right)
        | :? MethodCallExpression as m when
            not (isNull m.Object)
            && m.Object.Type.IsArray
            && (m.Method.Name = "Get" || m.Method.Name = "Address")
            && m.Arguments.Count = 1
            ->
            Some(m.Object, m.Arguments.[0])
        | :? IndexExpression as idx when idx.Arguments.Count = 1 && (idx.Object.Type.IsArray || typeof<System.Collections.IEnumerable>.IsAssignableFrom idx.Object.Type) ->
            Some(idx.Object, idx.Arguments.[0])
        | _ -> None

    /// Whether an assembly is one of .NET or of F#, by its name; asked of every call in every query, and the name is made anew each time.
    let private areOfDotNet = System.Runtime.CompilerServices.ConditionalWeakTable<System.Reflection.Assembly, obj>()

    let internal isOfDotNet (assembly: System.Reflection.Assembly) : bool =
        areOfDotNet.GetValue(assembly, fun assembly ->
            let name = assembly.GetName().Name
            box (name = "System"
                 || name = "mscorlib"
                 || name = "netstandard"
                 || name = "FSharp.Core"
                 || name.StartsWith("System.", StringComparison.Ordinal)
                 || name.StartsWith("Microsoft.VisualBasic", StringComparison.Ordinal)))
        |> unbox

    /// The names of the lambda parameters an expression reads and does not declare itself.
    let internal freeParameters (expr: Expression) : Set<string> =
        let read = System.Collections.Generic.HashSet<string>()
        let declared = System.Collections.Generic.HashSet<string>()
        { new ExpressionVisitor() with
            override _.VisitParameter(node: ParameterExpression) =
                if not (isNull node.Name) then read.Add node.Name |> ignore
                node :> Expression
            override this.VisitLambda<'T>(node: Expression<'T>) =
                for p in node.Parameters do
                    if not (isNull p.Name) then declared.Add p.Name |> ignore
                base.VisitLambda node
        }.Visit expr
        |> ignore
        read.ExceptWith declared
        Set.ofSeq read

    /// Whether two values of a key are of one group: nulls are equal, and so are NaNs, which `==` tells apart. None for a type
    /// without an equality the engine knows.
    let internal sameKeyValue (a: Expression) (b: Expression) : Expression option =
        match ClrTypeHelper.UnwrapCoreType a.Type with
        | core when core = typeof<float> || core = typeof<float32> ->
            Some(Expression.Call(typeof<obj>, "Equals", [||], Expression.Convert(a, typeof<obj>), Expression.Convert(b, typeof<obj>)))
        | _ -> try Some(Expression.Equal(a, b)) with :? InvalidOperationException -> None
