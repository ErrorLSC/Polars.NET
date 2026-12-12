namespace Kaminari.Sazanami.Encodings;

/// <summary>
/// Bit widths 1–64 as types, for kernels generated per width (their shifts and offsets constants): the bit-unpacking
/// kernels least significant bit first (<see cref="BitUnpack"/>) and most significant bit first
/// (<see cref="BitUnpackingMsb"/>).
/// </summary>
internal static class BitWidths
{
    internal interface IBits
    {
        static abstract int Value { get; }
    }

    internal readonly struct B1 : IBits { public static int Value => 1; }
    internal readonly struct B2 : IBits { public static int Value => 2; }
    internal readonly struct B3 : IBits { public static int Value => 3; }
    internal readonly struct B4 : IBits { public static int Value => 4; }
    internal readonly struct B5 : IBits { public static int Value => 5; }
    internal readonly struct B6 : IBits { public static int Value => 6; }
    internal readonly struct B7 : IBits { public static int Value => 7; }
    internal readonly struct B8 : IBits { public static int Value => 8; }
    internal readonly struct B9 : IBits { public static int Value => 9; }
    internal readonly struct B10 : IBits { public static int Value => 10; }
    internal readonly struct B11 : IBits { public static int Value => 11; }
    internal readonly struct B12 : IBits { public static int Value => 12; }
    internal readonly struct B13 : IBits { public static int Value => 13; }
    internal readonly struct B14 : IBits { public static int Value => 14; }
    internal readonly struct B15 : IBits { public static int Value => 15; }
    internal readonly struct B16 : IBits { public static int Value => 16; }
    internal readonly struct B17 : IBits { public static int Value => 17; }
    internal readonly struct B18 : IBits { public static int Value => 18; }
    internal readonly struct B19 : IBits { public static int Value => 19; }
    internal readonly struct B20 : IBits { public static int Value => 20; }
    internal readonly struct B21 : IBits { public static int Value => 21; }
    internal readonly struct B22 : IBits { public static int Value => 22; }
    internal readonly struct B23 : IBits { public static int Value => 23; }
    internal readonly struct B24 : IBits { public static int Value => 24; }
    internal readonly struct B25 : IBits { public static int Value => 25; }
    internal readonly struct B26 : IBits { public static int Value => 26; }
    internal readonly struct B27 : IBits { public static int Value => 27; }
    internal readonly struct B28 : IBits { public static int Value => 28; }
    internal readonly struct B29 : IBits { public static int Value => 29; }
    internal readonly struct B30 : IBits { public static int Value => 30; }
    internal readonly struct B31 : IBits { public static int Value => 31; }
    internal readonly struct B32 : IBits { public static int Value => 32; }
    internal readonly struct B33 : IBits { public static int Value => 33; }
    internal readonly struct B34 : IBits { public static int Value => 34; }
    internal readonly struct B35 : IBits { public static int Value => 35; }
    internal readonly struct B36 : IBits { public static int Value => 36; }
    internal readonly struct B37 : IBits { public static int Value => 37; }
    internal readonly struct B38 : IBits { public static int Value => 38; }
    internal readonly struct B39 : IBits { public static int Value => 39; }
    internal readonly struct B40 : IBits { public static int Value => 40; }
    internal readonly struct B41 : IBits { public static int Value => 41; }
    internal readonly struct B42 : IBits { public static int Value => 42; }
    internal readonly struct B43 : IBits { public static int Value => 43; }
    internal readonly struct B44 : IBits { public static int Value => 44; }
    internal readonly struct B45 : IBits { public static int Value => 45; }
    internal readonly struct B46 : IBits { public static int Value => 46; }
    internal readonly struct B47 : IBits { public static int Value => 47; }
    internal readonly struct B48 : IBits { public static int Value => 48; }
    internal readonly struct B49 : IBits { public static int Value => 49; }
    internal readonly struct B50 : IBits { public static int Value => 50; }
    internal readonly struct B51 : IBits { public static int Value => 51; }
    internal readonly struct B52 : IBits { public static int Value => 52; }
    internal readonly struct B53 : IBits { public static int Value => 53; }
    internal readonly struct B54 : IBits { public static int Value => 54; }
    internal readonly struct B55 : IBits { public static int Value => 55; }
    internal readonly struct B56 : IBits { public static int Value => 56; }
    internal readonly struct B57 : IBits { public static int Value => 57; }
    internal readonly struct B58 : IBits { public static int Value => 58; }
    internal readonly struct B59 : IBits { public static int Value => 59; }
    internal readonly struct B60 : IBits { public static int Value => 60; }
    internal readonly struct B61 : IBits { public static int Value => 61; }
    internal readonly struct B62 : IBits { public static int Value => 62; }
    internal readonly struct B63 : IBits { public static int Value => 63; }
    internal readonly struct B64 : IBits { public static int Value => 64; }
}
