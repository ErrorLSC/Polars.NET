using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Kernels;

/// <summary>Functions of a column of strings or binaries as whole Arrow arrays, for an engine that asks for them back: the same bodies the blocks of ours run.</summary>
internal static class TextFunctions
{
    /// <summary>Each text in title case (<see cref="TitleCase"/>); null for null.</summary>
    public static IArrowArray TitleCased(IArrowArray texts) => Mapped(texts, StringViewType.Default, TitleCase.Most, TitleCase.Write);

    /// <summary>The digest of each value's bytes; null for null.</summary>
    public static IArrowArray Digested(IArrowArray values, DigestKind kind) => Mapped(values, BinaryViewType.Default, static _ => 32, (value, to) => TextBlocks.WriteDigest(kind, value, to));

    /// <summary>The most bytes a function makes of one value.</summary>
    private delegate int Room(ReadOnlySpan<byte> value);

    /// <summary>What a function makes of one value: the bytes written.</summary>
    private delegate int Body(ReadOnlySpan<byte> value, Span<byte> to);

    private static IArrowArray Mapped(IArrowArray values, IArrowType type, Room most, Body body)
    {
        using NativeBinaryViewBuilder builder = new(type);
        using NativeByteBuffer made = new();
        builder.Reserve(values.Length, 0);
        for (int i = 0; i < values.Length; i++)
        {
            if (values.IsNull(i))
            {
                builder.AppendNull();
                continue;
            }
            ReadOnlySpan<byte> value = ArrowBytes.Of(values, i);
            made.EnsureCapacity(most(value));
            builder.Append(made.Span[..body(value, made.Span)]);
        }
        return builder.ExportArray();
    }
}
