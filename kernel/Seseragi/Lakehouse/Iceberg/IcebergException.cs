namespace Kaminari.Seseragi.Lakehouse.Iceberg;

/// <summary>An Iceberg table could not be read, or its metadata is not valid.</summary>
public class IcebergException : Exception
{
    /// <summary>Creates an exception with a message.</summary>
    public IcebergException(string message) : base(message) { }

    /// <summary>Creates an exception that wraps the failure underneath it.</summary>
    public IcebergException(string message, Exception? inner) : base(message, inner) { }
}

/// <summary>There is no Iceberg table at the location (no metadata file was found), or the catalog has none of the name.</summary>
/// <param name="message">What is missing.</param>
/// <param name="inner">The failure that told it (a catalog's 404), or null.</param>
public sealed class IcebergTableNotFoundException(string message, Exception? inner = null) : IcebergException(message, inner);
