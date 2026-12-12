using Kaminari.Sazanami.Data.Mapping;

namespace Kaminari.Sazanami.Variants;

/// <summary>
/// A Variant value (the Parquet Variant encoding's metadata and value) as a member of a row: rows read with
/// <c>ReadRows</c> point into their batch (nothing copied, nothing allocated per row) and are readable until the reader
/// moves past that batch, after which reading throws <see cref="ObjectDisposedException"/>; <see cref="Copy"/> keeps a
/// value; rows read with <c>ReadList</c> stay readable (each batch's values copied once). <c>default</c> is the
/// Variant null. <see cref="VariantValue"/> views the bytes to read them.
/// </summary>
/// <remarks>
/// The bytes are not checked when a variant is made: reading them (<see cref="Kind"/>, <see cref="AsValue"/>) checks
/// what it reads, <see cref="ToJson"/> and <see cref="Validate"/> check everything.
/// </remarks>
public readonly struct Variant : IEquatable<Variant>
{
    private static readonly byte[] NoNames = [0x01, 0, 0]; // version 1, no names
    private static readonly byte[] NullValue = [0x00];

    // A batch's values and the row (borrowed or kept), or one array of metadata then value split at _row (a copy).
    private readonly object? _owner;
    private readonly int _row;

    /// <summary>A variant of copies of <paramref name="metadata"/> and <paramref name="value"/> (one array).</summary>
    /// <exception cref="ArgumentException">The value is empty (no Variant value is).</exception>
    public Variant(ReadOnlySpan<byte> metadata, ReadOnlySpan<byte> value)
    {
        if (value.IsEmpty) throw new ArgumentException("A Variant value is never empty.", nameof(value));
        byte[] bytes = GC.AllocateUninitializedArray<byte>(metadata.Length + value.Length);
        metadata.CopyTo(bytes);
        value.CopyTo(bytes.AsSpan(metadata.Length));
        (_owner, _row) = (bytes, metadata.Length);
    }

    /// <summary>Row <paramref name="row"/> of a batch's values.</summary>
    internal Variant(BorrowedValues values, int row) => (_owner, _row) = (values, row);

    /// <summary>The Variant null (also <c>default</c>).</summary>
    public static Variant Null => default;

    /// <summary>The metadata: the dictionary of field names the value's objects name by number.</summary>
    /// <exception cref="ObjectDisposedException">The value pointed into a batch the reader has freed.</exception>
    public ReadOnlySpan<byte> Metadata => _owner switch
    {
        BorrowedValues values => values.Metadata(_row),
        byte[] bytes => bytes.AsSpan(0, _row),
        _ => NoNames,
    };

    /// <summary>The value's bytes.</summary>
    /// <exception cref="ObjectDisposedException">The value pointed into a batch the reader has freed.</exception>
    public ReadOnlySpan<byte> Value => _owner switch
    {
        BorrowedValues values => values.Value(_row),
        byte[] bytes => bytes.AsSpan(_row),
        _ => NullValue,
    };

    /// <summary>What the value is.</summary>
    /// <exception cref="InvalidDataException">The value's header is not a Variant one.</exception>
    public VariantKind Kind => AsValue().Kind;

    /// <summary>The value viewed in place, to read it (fields, elements, primitives) without copying.</summary>
    public VariantValue AsValue() => new(new VariantMetadata(Metadata), Value);

    /// <summary>The value at <paramref name="path"/>, viewed in place (a <see cref="Variant"/> of it: <c>new Variant(found.Metadata.Bytes, found.Bytes)</c>); false where the path finds nothing.</summary>
    /// <exception cref="InvalidDataException">The bytes on the path break the Variant encoding.</exception>
    public bool TryGet(VariantPath path, out VariantValue found)
    {
        VariantValue root = AsValue();
        return VariantGet.TryGet(root, path, out found);
    }

    /// <summary>A copy that stays readable whatever happens to the batch this one came from (one array).</summary>
    public Variant Copy() => _owner is null or byte[] ? this : new Variant(Metadata, Value);

    /// <summary>The value as JSON text (checked whole first), as <see cref="VariantJson.ToJson"/> renders it.</summary>
    /// <exception cref="InvalidDataException">The bytes break the Variant encoding.</exception>
    public string ToJson() => VariantJson.ToJson(Metadata, Value);

    /// <summary>Checks the metadata and the value whole (<see cref="VariantValue.Validate"/>).</summary>
    /// <exception cref="InvalidDataException">The first rule broken, and where.</exception>
    public void Validate() => VariantValue.Validate(Metadata, Value);

    /// <summary>The value as JSON text, or a note of what is wrong with it.</summary>
    public override string ToString()
    {
        try
        {
            return ToJson();
        }
        catch (Exception e) when (e is InvalidDataException or ObjectDisposedException)
        {
            return $"(no Variant value: {e.Message})";
        }
    }

    /// <summary>Whether both hold the same bytes (metadata and value).</summary>
    public bool Equals(Variant other) => Metadata.SequenceEqual(other.Metadata) && Value.SequenceEqual(other.Value);

    public override bool Equals(object? obj) => obj is Variant other && Equals(other);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.AddBytes(Metadata);
        hash.AddBytes(Value);
        return hash.ToHashCode();
    }

    public static bool operator ==(Variant left, Variant right) => left.Equals(right);

    public static bool operator !=(Variant left, Variant right) => !left.Equals(right);
}
