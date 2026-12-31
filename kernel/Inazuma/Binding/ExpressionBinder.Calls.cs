using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Udf;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Binding;

// Methods of .NET code: the user's, and .NET's own that no operator stands for.
internal sealed partial class ExpressionBinder
{
    /// <summary>The register of what a method gives; <see cref="None"/> where it is not called, noted with the reason. Null for another expression.</summary>
    private int? Called(ScalarExpr e, string node)
    {
        if (e is not ScalarExpr.Udf { invoker: UdfInvoker.Call { Item: { Method: not null } call } } udf) return null;
        // On the rows of a branch alone: elsewhere it is null.
        if (call.IsGuarded && udf.args.Last() is var guard && !IsTrue(guard))
        {
            ScalarExpr always = ScalarExpr.NewUdf(udf.name, ListModule.OfSeq([.. udf.args.SkipLast(1), ScalarExpr.NewLiteral(LiteralValue.NewBool(true))]), udf.returnType, udf.invoker);
            return Bind(ScalarExpr.NewConditional(guard, always, ScalarExpr.NewLiteral(LiteralValue.NewNull(udf.returnType))), node);
        }
        UserFunction? function = null;
        string refusal = "an argument of it is computed by .NET, not by the engine";
        UserArgument[] given = [.. call.Arguments?.Value ?? ListModule.Empty<UserArgument>()];
        if (given.Length > 0) function = UserFunctions.Find(call.Method, [.. given.Select(static g => g.IsValue)], out refusal);
        if (function is null)
        {
            Note($"{node}: {ExactExpressions.Text(Shown(e))}: {refusal}");
            return None;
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
            if (register == None) return None;
            arguments[p] = new UserInput(inputs.Count, TypeOf(register), !parameter.TakesNull || p == 0 && UserFunctions.IsOnFirst(call.Method));
            inputs.Add(register);
        }
        return Failing(e, function.Result.Stored, [.. inputs], true, true, OwnDigits(function.Result.Stored), node, (target, active, _) => new UserCallStep(target, [.. inputs], function, arguments, active!));
    }
}
