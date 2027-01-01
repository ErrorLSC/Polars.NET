using System.Globalization;
using System.Text;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;

/// <summary>Which files are of one partition.</summary>
internal static class PartitionTuples
{
    /// <summary>
    /// A partition tuple (values as the manifests read them, of the types the table binds them to) as a key: equal for
    /// tuples the spec counts as one partition (floats and doubles by their bits, NaN by one, as Java's
    /// <c>floatToIntBits</c>). Each value's text is length-prefixed: no string value makes two tuples one key.
    /// </summary>
    public static string TupleKey(object?[] values)
    {
        var key = new StringBuilder();
        foreach (object? v in values)
        {
            string text = v switch
            {
                null => "",
                byte[] b => "b" + Convert.ToHexString(b),
                float f => "f" + BitConverter.SingleToInt32Bits(float.IsNaN(f) ? float.NaN : f).ToString(CultureInfo.InvariantCulture),
                double d => "d" + BitConverter.DoubleToInt64Bits(double.IsNaN(d) ? double.NaN : d).ToString(CultureInfo.InvariantCulture),
                IFormattable x => x.GetType().Name + x.ToString(null, CultureInfo.InvariantCulture),
                _ => v.GetType().Name + v,
            };
            if (v is null) key.Append('-');
            else key.Append(text.Length.ToString(CultureInfo.InvariantCulture));
            key.Append(':').Append(text);
        }
        return key.ToString();
    }

    /// <summary>A file's partition as a key: its spec and its tuple's <see cref="TupleKey"/>.</summary>
    public static (int SpecId, string Tuple) FileKey(ContentFile file) => (file.SpecId, TupleKey(file.Partition));
}
