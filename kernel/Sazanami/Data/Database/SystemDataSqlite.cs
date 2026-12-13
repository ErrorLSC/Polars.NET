using System.Data;

namespace Kaminari.Sazanami.Data.Database;

/// <summary>
/// The readers of System.Data.SQLite. Unlike Microsoft.Data.Sqlite, it takes a column's type from its declaration and
/// refuses most values of another. SQLite stores 64 bits whatever was declared, though, and the provider's
/// <c>GetInt32</c> of an INT column wraps a larger value. (A blob in a text column comes decoded: nothing the provider
/// gives tells it from text.)
/// </summary>
internal static class SystemDataSqlite
{
    public static bool Gives(IDataReader reader) => reader.GetType().Namespace == "System.Data.SQLite";

    /// <summary>The type that holds what SQLite can store in a column the provider gives as <paramref name="declared"/>.</summary>
    public static Type Stored(Type declared) => Type.GetTypeCode(declared) switch
    {
        TypeCode.SByte or TypeCode.Byte or TypeCode.Int16 or TypeCode.UInt16 or TypeCode.Int32 or TypeCode.UInt32 or TypeCode.UInt64 => typeof(long),
        TypeCode.Single => typeof(double),
        _ => declared,
    };
}
