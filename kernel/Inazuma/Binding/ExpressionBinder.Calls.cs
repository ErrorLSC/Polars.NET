using System.Reflection;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Data.Udf;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Binding;

// Methods of .NET code: the user's, and .NET's own that no operator stands for.
internal sealed partial class ExpressionBinder
{
    /// <summary>The register of what a method gives; <see cref="None"/> where it is not called, noted with the reason. Null for another expression.</summary>
    private int? Called(ScalarExpr e, string node)
    {
        if (e is ScalarExpr.Udf { invoker: UdfInvoker.SingleBatch or UdfInvoker.MultiBatch } whole) return OfColumns(whole, node);
        if (e is not ScalarExpr.Udf { invoker: UdfInvoker.Call { Item: { Method: not null } call } } udf) return null;
        // On the rows of a branch alone: elsewhere it is null.
        if (call.IsGuarded && udf.args.Last() is var guard && !IsTrue(guard))
        {
            ScalarExpr always = ScalarExpr.NewUdf(udf.name, ListModule.OfSeq([.. udf.args.SkipLast(1), ScalarExpr.NewLiteral(LiteralValue.NewBool(true))]), udf.returnType, udf.invoker);
            return Bind(ScalarExpr.NewConditional(guard, always, ScalarExpr.NewLiteral(LiteralValue.NewNull(udf.returnType))), node);
        }
        if (Given(call.Method, call, udf, node) is not var (function, inputs, arguments)) return None;
        return Failing(e, function.Result.Stored, inputs, true, true, OwnDigits(function.Result.Stored), node, (target, active, _) => new UserCallStep(target, inputs, function, arguments, active!));
    }

    // The register of what a function gives that takes whole columns.
    private int OfColumns(ScalarExpr.Udf udf, string node)
    {
        Func<IReadOnlyList<IArrowArray>, IArrowArray>? function = udf.invoker switch
        {
            UdfInvoker.SingleBatch { callback: Func<IArrowArray, IArrowArray> one } => columns => one(columns[0]),
            UdfInvoker.MultiBatch { callback: Func<IReadOnlyList<IArrowArray>, IArrowArray> several } => several,
            _ => null,
        };
        if (function is null || udf.args.IsEmpty || udf.returnType is not LogicalType.Arrow { arrowType: var given } || StorageTypes.Carried(given) is null)
        {
            Note($"{node}: {ExactExpressions.Text(Shown(udf))}: a function of whole columns that the engine does not call");
            return None;
        }
        int[] inputs = [.. udf.args.Select(a => Bind(a, node))];
        if (inputs.Contains(None)) return None;
        IArrowType[] types = [.. inputs.Select(TypeOf)];
        return Failing(udf, given, inputs, true, true, OwnDigits(given), node, (target, active, _) => new BatchCallStep(target, inputs, types, given, udf.name, function, active!));
    }

    /// <summary>How a method is called, the registers it reads and what each of its parameters is given; null where it is not called, noted with the reason.</summary>
    private (UserFunction Function, int[] Inputs, IUserArgument[] Arguments)? Given(MethodInfo? method, UserCall call, ScalarExpr.Udf udf, string node)
    {
        UserFunction? function = null;
        bool scans = udf.invoker.IsScan;
        string refusal = "an argument of it is computed by .NET, not by the engine";
        UserArgument[] given = [.. call.Arguments?.Value ?? ListModule.Empty<UserArgument>()];
        if (method is null && scans) function = UserFunctions.FindScan(call, call.Body, [.. call.Parameters], out refusal);
        else if (given.Length > 0 && method is not null) function = UserFunctions.Find(method, [.. given.Select(static g => g.IsValue)], out refusal, scans: scans);
        if (function is null)
        {
            Note($"{node}: {ExactExpressions.Text(Shown(udf))}: {refusal}");
            return null;
        }
        // An input is read by the parameters it is given to; one stored as another type than theirs is cast to it first.
        List<int> inputs = [];
        IUserArgument[] arguments = new IUserArgument[function.Parameters.Length];
        for (int p = 0; p < arguments.Length; p++)
        {
            if (given[p] is UserArgument.Value { value: var value })
            {
                arguments[p] = new UserConstant(value);
                continue;
            }
            UserValue parameter = function.Parameters[p];
            int register = Bind(udf.args[((UserArgument.Input)given[p]).index], node);
            if (register != None && !parameter.IsReadFrom(TypeOf(register))) register = Bind(ScalarExpr.NewCast(Name(register), LogicalType.NewArrow(parameter.Stored), true), node);
            if (register == None) return null;
            arguments[p] = new UserInput(inputs.Count, TypeOf(register), !parameter.TakesNull || p == 0 && method is not null && UserFunctions.IsOnFirst(method));
            inputs.Add(register);
        }
        return (function, [.. inputs], arguments);
    }
}
