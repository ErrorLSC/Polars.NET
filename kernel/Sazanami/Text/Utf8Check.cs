using System.Runtime.CompilerServices;
using System.Runtime.Intrinsics;
using System.Text.Unicode;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// Whether bytes are UTF-8, for texts beyond ASCII: 32 bytes at a time, where .NET's check goes from one character to the next as soon as they are not ASCII (Cyrillic at
/// 1 to 2 GB/s). Each byte is looked at with the three before it, loaded beside it: no byte shuffles, which the .NET 8 JIT does not accelerate.
/// </summary>
internal static unsafe class Utf8Check
{
    /// <summary>The bytes before a text that <see cref="IsValid"/> may read, whatever they hold.</summary>
    public const int Before = 3;

    /// <summary>Whether the <paramref name="length"/> bytes at <paramref name="text"/> are UTF-8. The <see cref="Before"/> bytes in front of them are read too.</summary>
    public static bool IsValid(byte* text, int length)
    {
        if (length >= 32 && Vector256.IsHardwareAccelerated) return Wide(text, length);
        if (length >= 16 && Vector128.IsHardwareAccelerated) return Narrow(text, length);
        return Utf8.IsValid(new ReadOnlySpan<byte>(text, length));
    }

    private static bool Wide(byte* text, int length)
    {
        // What lies in front of the text is no part of it.
        Vector256<ulong> wrong = Wrong(Vector256.Load(text),
            Vector256.Load(text - 1) & Vector256.Create(0xFFFF_FFFF_FFFF_FF00, ulong.MaxValue, ulong.MaxValue, ulong.MaxValue).AsByte(),
            Vector256.Load(text - 2) & Vector256.Create(0xFFFF_FFFF_FFFF_0000, ulong.MaxValue, ulong.MaxValue, ulong.MaxValue).AsByte(),
            Vector256.Load(text - 3) & Vector256.Create(0xFFFF_FFFF_FF00_0000, ulong.MaxValue, ulong.MaxValue, ulong.MaxValue).AsByte()).AsUInt64();
        byte* last = text + length - 32;
        for (byte* at = text + 32; at < last; at += 32) wrong |= At(at).AsUInt64();
        if (length >= 35) wrong |= At(last).AsUInt64();
        else for (byte* at = text + 32; at < text + length; at++) if (!Follows(at)) return false;
        return wrong == default && Ends(text + length);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static Vector256<byte> At(byte* at) => Wrong(Vector256.Load(at), Vector256.Load(at - 1), Vector256.Load(at - 2), Vector256.Load(at - 3));

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static Vector256<byte> Wrong(Vector256<byte> bytes, Vector256<byte> one, Vector256<byte> two, Vector256<byte> three)
        {
            // A byte that goes on with a character (10xxxxxx) stands where one before it says so, and nowhere else.
            Vector256<byte> goesOn = Vector256.Equals(bytes & Vector256.Create((byte)0xC0), Vector256.Create((byte)0x80));
            Vector256<byte> asked = AtLeast(one, 0xC0) | AtLeast(two, 0xE0) | AtLeast(three, 0xF0);
            // No byte begins a character that a shorter one writes, or one past the last (C0, C1, F5 and on); nor does the second byte (E0, F0: too short; ED: a surrogate; F4: past the last).
            return (goesOn ^ asked) | Vector256.Equals(bytes & Vector256.Create((byte)0xFE), Vector256.Create((byte)0xC0)) | AtLeast(bytes, 0xF5)
                | (Vector256.Equals(one, Vector256.Create((byte)0xE0)) & ~AtLeast(bytes, 0xA0)) | (Vector256.Equals(one, Vector256.Create((byte)0xED)) & AtLeast(bytes, 0xA0))
                | (Vector256.Equals(one, Vector256.Create((byte)0xF0)) & ~AtLeast(bytes, 0x90)) | (Vector256.Equals(one, Vector256.Create((byte)0xF4)) & AtLeast(bytes, 0x90));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static Vector256<byte> AtLeast(Vector256<byte> bytes, byte least) => Vector256.Equals(Vector256.Max(bytes, Vector256.Create(least)), bytes);
    }

    private static bool Narrow(byte* text, int length)
    {
        Vector128<ulong> wrong = Wrong(Vector128.Load(text), Vector128.Load(text - 1) & Vector128.Create(0xFFFF_FFFF_FFFF_FF00, ulong.MaxValue).AsByte(),
            Vector128.Load(text - 2) & Vector128.Create(0xFFFF_FFFF_FFFF_0000, ulong.MaxValue).AsByte(), Vector128.Load(text - 3) & Vector128.Create(0xFFFF_FFFF_FF00_0000, ulong.MaxValue).AsByte()).AsUInt64();
        byte* last = text + length - 16;
        for (byte* at = text + 16; at < last; at += 16) wrong |= At(at).AsUInt64();
        if (length >= 19) wrong |= At(last).AsUInt64();
        else for (byte* at = text + 16; at < text + length; at++) if (!Follows(at)) return false;
        return wrong == default && Ends(text + length);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static Vector128<byte> At(byte* at) => Wrong(Vector128.Load(at), Vector128.Load(at - 1), Vector128.Load(at - 2), Vector128.Load(at - 3));

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static Vector128<byte> Wrong(Vector128<byte> bytes, Vector128<byte> one, Vector128<byte> two, Vector128<byte> three)
        {
            Vector128<byte> goesOn = Vector128.Equals(bytes & Vector128.Create((byte)0xC0), Vector128.Create((byte)0x80));
            Vector128<byte> asked = AtLeast(one, 0xC0) | AtLeast(two, 0xE0) | AtLeast(three, 0xF0);
            return (goesOn ^ asked) | Vector128.Equals(bytes & Vector128.Create((byte)0xFE), Vector128.Create((byte)0xC0)) | AtLeast(bytes, 0xF5)
                | (Vector128.Equals(one, Vector128.Create((byte)0xE0)) & ~AtLeast(bytes, 0xA0)) | (Vector128.Equals(one, Vector128.Create((byte)0xED)) & AtLeast(bytes, 0xA0))
                | (Vector128.Equals(one, Vector128.Create((byte)0xF0)) & ~AtLeast(bytes, 0x90)) | (Vector128.Equals(one, Vector128.Create((byte)0xF4)) & AtLeast(bytes, 0x90));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static Vector128<byte> AtLeast(Vector128<byte> bytes, byte least) => Vector128.Equals(Vector128.Max(bytes, Vector128.Create(least)), bytes);
    }

    // The same of one byte, with three of the text before it.
    private static bool Follows(byte* at)
    {
        byte b = *at, one = at[-1];
        bool asked = one >= 0xC0 || at[-2] >= 0xE0 || at[-3] >= 0xF0;
        return (b & 0xC0) == 0x80 == asked && (b & 0xFE) != 0xC0 && b < 0xF5 && one switch { 0xE0 => b >= 0xA0, 0xED => b < 0xA0, 0xF0 => b >= 0x90, 0xF4 => b < 0x90, _ => true };
    }

    // Whether no character goes on behind the text's end.
    private static bool Ends(byte* end) => end[-1] < 0xC0 && end[-2] < 0xE0 && end[-3] < 0xF0;
}
