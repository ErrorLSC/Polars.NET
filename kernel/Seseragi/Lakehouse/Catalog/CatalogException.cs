using System.Net;

namespace Kaminari.Seseragi.Lakehouse.Catalog;

/// <summary>
/// A catalog request failed: the service answered with an error status, could not be reached,
/// or sent a response that could not be understood.
/// </summary>
public class CatalogException : Exception
{
    /// <summary>The HTTP status of the response, or null when no response arrived.</summary>
    public HttpStatusCode? StatusCode { get; }

    /// <summary>The response body, truncated, when the service sent one.</summary>
    public string? ResponseBody { get; }

    /// <summary>What the service said in its own error model (read from the whole body), when it answered with one.</summary>
    internal string? Said { get; init; }

    /// <summary>Creates an exception with a message.</summary>
    public CatalogException(string message) : base(message) { }

    /// <summary>Creates an exception that wraps the failure underneath it.</summary>
    public CatalogException(string message, Exception inner) : base(message, inner) { }

    /// <summary>Creates an exception for an error response.</summary>
    public CatalogException(string message, HttpStatusCode statusCode, string? responseBody) : base(message)
    {
        StatusCode = statusCode;
        ResponseBody = responseBody;
    }

    /// <summary>Creates an exception with the answer of <paramref name="inner"/> (its status and body), told in other words.</summary>
    protected CatalogException(string message, HttpStatusCode? statusCode, string? responseBody, Exception inner) : base(message, inner)
    {
        StatusCode = statusCode;
        ResponseBody = responseBody;
    }

    /// <summary>This failure told in the words of the operation it failed (its response kept; this exception inside).</summary>
    public CatalogException Explained(string message) => new(message, StatusCode, ResponseBody, this) { Said = Said };
}

/// <summary>
/// The catalog gave no authorization for the client's credentials: its token endpoint refused them (its status and
/// body kept) or could not be reached.
/// </summary>
public sealed class CatalogAuthorizationException : CatalogException
{
    /// <summary>Creates an exception for a failure of the token endpoint, keeping its answer.</summary>
    public CatalogAuthorizationException(string message, CatalogException inner)
        : base(message, (inner ?? throw new ArgumentNullException(nameof(inner))).StatusCode, inner.ResponseBody, inner) { }

    /// <summary>Creates an exception for a token answer that cannot be used.</summary>
    public CatalogAuthorizationException(string message) : base(message) { }

    /// <summary>Creates an exception for credentials that could not be had (the failure underneath it inside).</summary>
    public CatalogAuthorizationException(string message, Exception inner) : base(message, inner) { }
}
