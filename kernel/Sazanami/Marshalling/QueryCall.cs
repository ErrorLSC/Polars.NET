using System.Collections.ObjectModel;
using System.Linq.Expressions;

namespace Kaminari.Sazanami.Marshalling;

/// <summary>A call of one of <see cref="Queryable"/>'s methods.</summary>
/// <param name="Name">The method's name.</param>
/// <param name="Types">What it is called over.</param>
/// <param name="Arguments">The query first.</param>
internal readonly record struct QueryCall(string Name, Type[] Types, ReadOnlyCollection<Expression> Arguments)
{
    /// <summary>The call an expression is; null for any other expression.</summary>
    public static QueryCall? Of(Expression expression) =>
        expression is MethodCallExpression { Method: var method, Arguments: var arguments } && method.DeclaringType == typeof(Queryable) ? new(method.Name, method.GetGenericArguments(), arguments) : null;

    /// <summary>What an expression is called in a message: the name of the method it calls, whosever that is, else its kind.</summary>
    public static string NameOf(Expression expression) => expression is MethodCallExpression { Method.Name: var name } ? name : expression.NodeType.ToString();

    /// <summary>A call of <paramref name="method"/>, one of theirs.</summary>
    public static MethodCallExpression To(Delegate method, params Expression[] arguments) => Expression.Call(method.Method, arguments);
}
