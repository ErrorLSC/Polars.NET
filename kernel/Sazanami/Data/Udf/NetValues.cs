using System.Reflection;

namespace Kaminari.Sazanami.Data.Udf;

/// <summary>
/// What .NET makes of several values in a constructor, or reads of one in a property, called once for each row: with the code of each call written here, so that they need
/// none generated (Native AOT).
/// </summary>
internal static class NetValues
{
    /// <summary><c>new decimal(low, middle, high, isNegative, scale)</c>, null where it throws.</summary>
    public static decimal? OfParts(int low, int middle, int high, bool isNegative, byte scale) => scale <= 28 ? new(low, middle, high, isNegative, scale) : null;

    /// <summary><c>new Guid(a, b, c, d, ..)</c>.</summary>
    public static Guid OfParts(int a, short b, short c, byte d, byte e, byte f, byte g, byte h, byte i, byte j, byte k) => new(a, b, c, d, e, f, g, h, i, j, k);

    public static MethodInfo DecimalOfParts { get; } = ((Func<int, int, int, bool, byte, decimal?>)OfParts).Method;

    public static MethodInfo GuidOfParts { get; } = ((Func<int, short, short, byte, byte, byte, byte, byte, byte, byte, byte, Guid>)OfParts).Method;

    /// <summary>How one of these is called; null for another method.</summary>
    public static UserFunction? Find(MethodInfo method) => method.DeclaringType switch
    {
        var t when t == typeof(NetValues) => method == DecimalOfParts ? s_decimalOfParts : s_guidOfParts,
        var t when t == typeof(Guid) => method.Name switch { "get_Version" => s_guidVersion, "get_Variant" => s_guidVariant, _ => null },
        var t when t == typeof(DateTimeOffset) && method.Name == "get_LocalDateTime" => s_localDateTime,
        _ => null,
    };

    private static readonly UserFunction s_decimalOfParts = UserFunction.Of<DecimalCall, decimal?>([UserValue.Of<int>(), UserValue.Of<int>(), UserValue.Of<int>(), UserValue.Of<bool>(), UserValue.Of<byte>()], UserValue.OrNull<decimal>());

    private static readonly UserFunction s_guidOfParts = UserFunction.Of<GuidCall, Guid>(
        [UserValue.Of<int>(), UserValue.Of<short>(), UserValue.Of<short>(), .. Enumerable.Range(0, 8).Select(static _ => UserValue.Of<byte>())], UserValue.Of<Guid>());

    private static readonly UserFunction s_guidVersion = UserFunction.Of<VersionCall, int>([UserValue.Of<Guid>()], UserValue.Of<int>());

    private static readonly UserFunction s_guidVariant = UserFunction.Of<VariantCall, int>([UserValue.Of<Guid>()], UserValue.Of<int>());

    private static readonly UserFunction s_localDateTime = UserFunction.Of<LocalCall, DateTime>([UserValue.Of<DateTimeOffset>()], UserValue.Of<DateTime>());

    private readonly struct DecimalCall(UserInputs inputs) : IUserCall<DecimalCall, decimal?>
    {
        private readonly UserColumn<int> _low = inputs.Column<int>(0), _middle = inputs.Column<int>(1), _high = inputs.Column<int>(2);
        private readonly UserColumn<bool> _isNegative = inputs.Column<bool>(3);
        private readonly UserColumn<byte> _scale = inputs.Column<byte>(4);

        public static DecimalCall Open(UserInputs inputs) => new(inputs);

        public decimal? Invoke(int row) => OfParts(_low[row], _middle[row], _high[row], _isNegative[row], _scale[row]);
    }

    private readonly struct GuidCall(UserInputs inputs) : IUserCall<GuidCall, Guid>
    {
        private readonly UserColumn<int> _a = inputs.Column<int>(0);
        private readonly UserColumn<short> _b = inputs.Column<short>(1), _c = inputs.Column<short>(2);
        private readonly UserColumn<byte> _d = inputs.Column<byte>(3), _e = inputs.Column<byte>(4), _f = inputs.Column<byte>(5), _g = inputs.Column<byte>(6);
        private readonly UserColumn<byte> _h = inputs.Column<byte>(7), _i = inputs.Column<byte>(8), _j = inputs.Column<byte>(9), _k = inputs.Column<byte>(10);

        public static GuidCall Open(UserInputs inputs) => new(inputs);

        public Guid Invoke(int row) => OfParts(_a[row], _b[row], _c[row], _d[row], _e[row], _f[row], _g[row], _h[row], _i[row], _j[row], _k[row]);
    }

    // (.NET 8, which this library is for, has neither property.)
    private readonly struct VersionCall(UserInputs inputs) : IUserCall<VersionCall, int>
    {
        private readonly UserColumn<Guid> _guids = inputs.Column<Guid>(0);

        public static VersionCall Open(UserInputs inputs) => new(inputs);

        public int Invoke(int row) => HalfOf(_guids[row], 7);
    }

    private readonly struct VariantCall(UserInputs inputs) : IUserCall<VariantCall, int>
    {
        private readonly UserColumn<Guid> _guids = inputs.Column<Guid>(0);

        public static VariantCall Open(UserInputs inputs) => new(inputs);

        public int Invoke(int row) => HalfOf(_guids[row], 8);
    }

    /// <summary>The upper four bits of a byte of a Guid.</summary>
    private static int HalfOf(Guid value, int at)
    {
        Span<byte> bytes = stackalloc byte[16];
        value.TryWriteBytes(bytes);
        return bytes[at] >> 4;
    }

    private readonly struct LocalCall(UserInputs inputs) : IUserCall<LocalCall, DateTime>
    {
        private readonly UserColumn<DateTimeOffset> _instants = inputs.Column<DateTimeOffset>(0);

        public static LocalCall Open(UserInputs inputs) => new(inputs);

        public DateTime Invoke(int row) => _instants[row].LocalDateTime;
    }
}
