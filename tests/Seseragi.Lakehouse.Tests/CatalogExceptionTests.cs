using System.Net;
using Kaminari.Seseragi.Lakehouse.Catalog;

namespace Seseragi.Lakehouse.Tests;

/// <summary>A catalog failure told in an operation's words keeps the service's answer.</summary>
public class CatalogExceptionTests
{
    [Fact]
    public void An_explained_failure_keeps_the_status_and_body_and_holds_the_original()
    {
        var original = new CatalogException("table not found", HttpStatusCode.NotFound, """{"error_code":"TABLE_DOES_NOT_EXIST"}""");
        CatalogException explained = original.Explained("Failed to resolve catalog table main.s.t: table not found");

        Assert.Equal("Failed to resolve catalog table main.s.t: table not found", explained.Message);
        Assert.Equal(HttpStatusCode.NotFound, explained.StatusCode);
        Assert.Equal("""{"error_code":"TABLE_DOES_NOT_EXIST"}""", explained.ResponseBody);
        Assert.Same(original, explained.InnerException);

        // No answer (a network failure): none to keep.
        CatalogException unanswered = new CatalogException("timed out", new TimeoutException()).Explained("Failed to delete table: timed out");
        Assert.Null(unanswered.StatusCode);
        Assert.Null(unanswered.ResponseBody);
    }
}
