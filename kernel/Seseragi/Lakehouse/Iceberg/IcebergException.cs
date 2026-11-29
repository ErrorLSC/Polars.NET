namespace Kaminari.Seseragi.Lakehouse.Iceberg;

/// <summary>An Iceberg table could not be read, or its metadata is not valid.</summary>
public class IcebergException : Exception
{
    /// <summary>Creates an exception with a message.</summary>
    public IcebergException(string message) : base(message) { }

    /// <summary>Creates an exception that wraps the failure underneath it.</summary>
    public IcebergException(string message, Exception? inner) : base(message, inner) { }
}

/// <summary>There is no Iceberg table at the location: no metadata file was found.</summary>
public sealed class IcebergTableNotFoundException(string message) : IcebergException(message);
