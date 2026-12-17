using System.Linq.Expressions;
using Polars.NET.Core.Linq;
using Kaminari.Samidare;

namespace Polars.CSharp.Tests;

public class PartialEvaluatorTests
{
    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Eval_StaticLiterals_LeavesIntact()
    {
        Expression<Func<int, bool>> expr = x => x > 42;
        var evaluated = (LambdaExpression)PartialEvaluator.eval(expr);

        var binary = Assert.IsType<BinaryExpression>(evaluated.Body, exactMatch: false);
        var right = Assert.IsType<ConstantExpression>(binary.Right);
        Assert.Equal(42, right.Value);
    }

    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Eval_ClosureVariable_FoldsToConstant()
    {
        var threshold = 100;
        Expression<Func<int, bool>> expr = x => x > threshold;
        var evaluated = (LambdaExpression)PartialEvaluator.eval(expr);

        var binary = Assert.IsType<BinaryExpression>(evaluated.Body, exactMatch: false);
        var right = Assert.IsType<ConstantExpression>(binary.Right);
        Assert.Equal(100, right.Value);
    }

    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Extract_StaticLiterals_LeavesAsConstants()
    {
        Expression<Func<int, bool>> expr = x => x > 42;
        var result = PartialEvaluator.extract(expr);

        Assert.Empty(result.Parameters);
        var lambda = Assert.IsType<LambdaExpression>(result.NormalizedExpression, exactMatch: false);
        var binary = Assert.IsType<BinaryExpression>(lambda.Body, exactMatch: false);
        var right = Assert.IsType<ConstantExpression>(binary.Right);
        Assert.Equal(42, right.Value);
    }

    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Extract_ClosureVariable_ExtractsParameter()
    {
        var container = "MED BOX";
        Expression<Func<string, bool>> expr = s => s == container;
        var result = PartialEvaluator.extract(expr);

        Assert.Single(result.Parameters);
        Assert.True(result.Parameters.ContainsKey("@p0"));
        var param = result.Parameters["@p0"];
        Assert.Equal("@p0", param.Name);
        Assert.Equal(typeof(string), param.Type);
        Assert.Equal("MED BOX", param.Value);

        var lambda = Assert.IsType<LambdaExpression>(result.NormalizedExpression, exactMatch: false);
        var binary = Assert.IsType<BinaryExpression>(lambda.Body, exactMatch: false);
        var rightParam = Assert.IsType<ParameterExpression>(binary.Right, exactMatch: false);
        Assert.Equal("@p0", rightParam.Name);
    }

    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Extract_MultipleClosureVariables_ExtractsAllInOrder()
    {
        var brand = "Brand#23";
        var container = "MED BOX";
        Expression<Func<string, string, bool>> expr = (b, c) => b == brand && c == container;
        var result = PartialEvaluator.extract(expr);

        Assert.Equal(2, result.Parameters.Count);
        Assert.Equal("Brand#23", result.Parameters["@p0"].Value);
        Assert.Equal("MED BOX", result.Parameters["@p1"].Value);

        var lambda = Assert.IsType<LambdaExpression>(result.NormalizedExpression, exactMatch: false);
        var binary = Assert.IsType<BinaryExpression>(lambda.Body, exactMatch: false);
        var leftComp = Assert.IsType<BinaryExpression>(binary.Left, exactMatch: false);
        var rightComp = Assert.IsType<BinaryExpression>(binary.Right, exactMatch: false);

        Assert.Equal("@p0", Assert.IsType<ParameterExpression>(leftComp.Right, exactMatch: false).Name);
        Assert.Equal("@p1", Assert.IsType<ParameterExpression>(rightComp.Right, exactMatch: false).Name);
    }

    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Extract_NestedClosure_FastReflection_ExtractsCorrectly()
    {
        var outerVar = "OuterValue";

        void Inner(string innerVar)
        {
            Expression<Func<string, bool>> expr = s => s == outerVar && s == innerVar;
            var result = PartialEvaluator.extract(expr);

            Assert.Equal(2, result.Parameters.Count);
            Assert.Equal("OuterValue", result.Parameters["@p0"].Value);
            Assert.Equal("InnerValue", result.Parameters["@p1"].Value);
        }

        Inner("InnerValue");
    }

    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Extract_ComplexSubtree_EvaluatesMaximalSubtree()
    {
        var offset = 10;
        Expression<Func<int, bool>> expr = x => x > offset + 5;
        var result = PartialEvaluator.extract(expr);

        Assert.Single(result.Parameters);
        Assert.Equal(15, result.Parameters["@p0"].Value);

        var lambda = Assert.IsType<LambdaExpression>(result.NormalizedExpression, exactMatch: false);
        var binary = Assert.IsType<BinaryExpression>(lambda.Body, exactMatch: false);
        var right = Assert.IsType<ParameterExpression>(binary.Right, exactMatch: false);
        Assert.Equal("@p0", right.Name);
    }

    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Substitute_RoundTrip_RestoresConstants()
    {
        var container = "MED BOX";
        Expression<Func<string, bool>> expr = s => s == container;

        var extracted = PartialEvaluator.extract(expr);
        var substituted = (LambdaExpression)PartialEvaluator.substituteExtracted(
            extracted.NormalizedExpression,
            extracted.Parameters
        );

        var binary = Assert.IsType<BinaryExpression>(substituted.Body, exactMatch: false);
        var right = Assert.IsType<ConstantExpression>(binary.Right);
        Assert.Equal("MED BOX", right.Value);
    }

    /// <summary>A node in several places (as expression builders make) is one node after evaluation: not a copy per path.</summary>
    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void A_Node_In_Several_Places_Stays_One()
    {
        int factor = 3;
        Expression<Func<int, int>> part = x => x * factor;
        var body = part.Body;
        for (int i = 0; i < 12; i++) body = Expression.Add(body, body);
        var lambda = Expression.Lambda<Func<int, int>>(body, part.Parameters);

        static void Shared(Expression e)
        {
            for (int level = 0; level < 12; level++)
            {
                var sum = Assert.IsAssignableFrom<BinaryExpression>(e);
                Assert.Same(sum.Left, sum.Right);
                e = sum.Left;
            }
            var product = Assert.IsAssignableFrom<BinaryExpression>(e);
            Assert.IsAssignableFrom<ConstantExpression>(product.Right);
        }

        Shared(((LambdaExpression)PartialEvaluator.eval(lambda)).Body);
        var extracted = PartialEvaluator.extract(lambda);
        // The captured value is one parameter.
        Assert.Single(extracted.Parameters);
        var normalized = ((LambdaExpression)extracted.NormalizedExpression).Body;
        Shared(((LambdaExpression)PartialEvaluator.substituteExtracted(extracted.NormalizedExpression, extracted.Parameters)).Body);
        Assert.IsAssignableFrom<BinaryExpression>(normalized);
    }

    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Eval_A_Lambdas_Own_Parameters_Do_Not_Keep_A_Value_From_Being_Evaluated()
    {
        Expression<Func<int, int>> expr = x => x + new[] { "0", null, "7" }.Count(w => w == null);
        var evaluated = (LambdaExpression)PartialEvaluator.eval(expr);

        var binary = Assert.IsType<BinaryExpression>(evaluated.Body, exactMatch: false);
        Assert.Equal(1, Assert.IsType<ConstantExpression>(binary.Right).Value);
    }

    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Eval_A_Lambda_That_Reads_The_Row_Is_Not_Evaluated()
    {
        Expression<Func<int, int>> expr = x => new[] { 1, 2 }.Count(a => new[] { 3, 4 }.Any(b => b > a + x));
        var evaluated = (LambdaExpression)PartialEvaluator.eval(expr);

        var count = Assert.IsType<MethodCallExpression>(evaluated.Body, exactMatch: false);
        Assert.Equal("Count", count.Method.Name);
        // The list itself reads no row: a value.
        Assert.IsType<ConstantExpression>(count.Arguments[0]);
    }

    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Eval_A_Query_Operators_Lambda_Stays_A_Lambda()
    {
        Expression<Func<IQueryable<int>, IQueryable<int>>> expr = q => q.Where(v => v > 1);
        var evaluated = (LambdaExpression)PartialEvaluator.eval(expr);

        var where = Assert.IsType<MethodCallExpression>(evaluated.Body, exactMatch: false);
        Assert.Equal(ExpressionType.Quote, where.Arguments[1].NodeType);
    }

    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Extract_A_Value_Computed_With_A_Lambda_Is_A_Parameter()
    {
        List<int> local = [1, 2, 3];
        Expression<Func<int, int>> expr = x => x + local.Count(l => l > 1);
        var result = PartialEvaluator.extract(expr);

        Assert.Equal(2, Assert.Single(result.Parameters).Value.Value);
    }

    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Extract_A_Value_Beside_One_That_Reads_The_Row_Is_The_Only_Parameter()
    {
        var threshold = 3;
        Expression<Func<string, bool>> expr = s => s.Length > threshold;
        var result = PartialEvaluator.extract(expr);

        Assert.Equal(3, Assert.Single(result.Parameters).Value.Value);
        var binary = Assert.IsType<BinaryExpression>(((LambdaExpression)result.NormalizedExpression).Body, exactMatch: false);
        Assert.IsType<MemberExpression>(binary.Left, exactMatch: false);
    }

    [Fact]
    [Trait("LINQ", "PartialEvaluator")]
    public void Extract_A_Node_Met_Again_Still_Reads_The_Row()
    {
        // One instance in two places, as expression builders make: met the second time, it still reads x.
        var x = Expression.Parameter(typeof(string), "x");
        var length = Expression.Property(x, nameof(string.Length));
        var expr = Expression.Lambda<Func<string, int>>(Expression.Add(length, Expression.Negate(length)), x);
        var result = PartialEvaluator.extract(expr);

        Assert.Empty(result.Parameters);
    }
}
