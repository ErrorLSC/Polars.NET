using System.Text;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// Reads dates and times from text by a format of <c>strptime</c>, compiled once: <c>%Y</c> (up to 4 digits), <c>%y</c> (69 to 99 of the 1900s, 00 to 68 of the 2000s),
/// <c>%m</c>, <c>%b</c> / <c>%h</c>, <c>%B</c>, <c>%d</c>, <c>%j</c>, <c>%a</c>, <c>%A</c> (a name of a day, which says nothing), <c>%H</c>, <c>%I</c>, <c>%p</c>, <c>%M</c>, <c>%S</c>,
/// <c>%f</c> (a fraction of a second of up to 6 digits), <c>%g</c> (up to 3), <c>%%</c>, and <c>%c</c>, <c>%x</c>, <c>%X</c>, <c>%T</c> for the ISO forms; <c>%-d</c> and the like as without the
/// sign. A number has as many digits as there are, up to its width; names are read in either case; white space stands for one white space or more, and is passed over before and behind the
/// whole. What a format does not say is that of 1900-01-01 00:00:00. (DuckDB's rules.)
/// </summary>
internal sealed class TimeReader
{
    private static readonly byte[][] MonthNames = [.. ((string[])["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"]).Select(Encoding.ASCII.GetBytes)];
    private static readonly byte[][] DayNames = [.. ((string[])["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]).Select(Encoding.ASCII.GetBytes)];

    /// <summary>The letter of a specifier (0: the text <paramref name="Text"/>, ' ': white space).</summary>
    private readonly record struct Piece(char Of, byte[]? Text = null);

    private readonly Piece[] _pieces;

    private TimeReader(Piece[] pieces) => _pieces = pieces;

    /// <exception cref="FormatException">The format has a specifier that is not read, or is empty.</exception>
    public static TimeReader Compile(string format)
    {
        ArgumentNullException.ThrowIfNull(format);
        if (format.Length == 0) throw new FormatException("The format is empty.");
        List<Piece> pieces = [];
        StringBuilder text = new();
        Add(format);
        Flush();
        return new([.. pieces]);

        void Add(string part)
        {
            for (int i = 0; i < part.Length; i++)
            {
                char c = part[i];
                if (char.IsWhiteSpace(c))
                {
                    Flush();
                    if (pieces is not [.., { Of: ' ' }]) pieces.Add(new(' '));
                    continue;
                }
                if (c != '%')
                {
                    text.Append(c);
                    continue;
                }
                int start = i++;
                if (i < part.Length && part[i] == '-' && i + 1 < part.Length && part[i + 1] is 'd' or 'm' or 'y' or 'H' or 'I' or 'M' or 'S' or 'j') i++;
                switch (i < part.Length ? part[i] : '\0')
                {
                    case '%': text.Append('%'); break;
                    case 'c': Add("%Y-%m-%d %H:%M:%S"); break;
                    case 'x': Add("%Y-%m-%d"); break;
                    case 'X' or 'T': Add("%H:%M:%S"); break;
                    case 'h': Specifier('b'); break;
                    case 'Y' or 'y' or 'm' or 'b' or 'B' or 'd' or 'j' or 'a' or 'A' or 'H' or 'I' or 'p' or 'M' or 'S' or 'f' or 'g': Specifier(part[i]); break;
                    default: throw new FormatException($"The format '{format}' cannot be read by: '{part[start..Math.Min(i + 1, part.Length)]}' is none of %Y %y %m %b %B %d %j %a %A %H %I %p %M %S %f %g %c %x %X %T %%.");
                }
            }
        }

        void Specifier(char of)
        {
            Flush();
            pieces.Add(new(of));
        }

        void Flush()
        {
            if (text.Length == 0) return;
            pieces.Add(new('\0', Encoding.UTF8.GetBytes(text.ToString())));
            text.Clear();
        }
    }

    /// <summary>The time <paramref name="text"/> says, in microseconds since 1970-01-01 00:00:00; false where it is not of the format, or there is no such day.</summary>
    public bool TryRead(ReadOnlySpan<byte> text, out long micros)
    {
        micros = 0;
        text = text.Trim(" \t\n\v\f\r"u8);
        int year = 1900, month = 1, day = 1, ofYear = 0, hour = 0, minute = 0, second = 0, fraction = 0;
        bool? afternoon = null;
        foreach (Piece piece in _pieces)
        {
            switch (piece.Of)
            {
                case '\0':
                    if (!text.StartsWith(piece.Text)) return false;
                    text = text[piece.Text!.Length..];
                    break;
                case ' ':
                {
                    // (Behind the whole, which is trimmed, there is none left to find.)
                    ReadOnlySpan<byte> rest = text.TrimStart(" \t\n\v\f\r"u8);
                    if (rest.Length == text.Length) return false;
                    text = rest;
                    break;
                }
                case 'Y': if (!Digits(ref text, 4, out year, out _)) return false; break;
                case 'y':
                    if (!Digits(ref text, 2, out year, out _)) return false;
                    year += year < 69 ? 2000 : 1900;
                    break;
                case 'm': if (!Digits(ref text, 2, out month, out _) || month is < 1 or > 12) return false; break;
                case 'd': if (!Digits(ref text, 2, out day, out _) || day is < 1 or > 31) return false; break;
                case 'j': if (!Digits(ref text, 3, out ofYear, out _) || ofYear is < 1 or > 366) return false; break;
                case 'H': if (!Digits(ref text, 2, out hour, out _) || hour > 23) return false; break;
                case 'I': if (!Digits(ref text, 2, out hour, out _) || hour is < 1 or > 12) return false; break;
                case 'M': if (!Digits(ref text, 2, out minute, out _) || minute > 59) return false; break;
                case 'S': if (!Digits(ref text, 2, out second, out _) || second > 59) return false; break;
                case 'f' or 'g':
                {
                    if (!Digits(ref text, piece.Of == 'f' ? 6 : 3, out fraction, out int digits)) return false;
                    for (; digits < 6; digits++) fraction *= 10;
                    break;
                }
                case 'b' or 'B':
                    if (!Name(ref text, MonthNames, piece.Of == 'b', out month)) return false;
                    break;
                case 'a' or 'A':
                    if (!Name(ref text, DayNames, piece.Of == 'a', out _)) return false;
                    break;
                case 'p':
                    if (text.Length < 2 || (text[1] | 0x20) != 'm' || (text[0] | 0x20) is not ('a' or 'p')) return false;
                    afternoon = (text[0] | 0x20) == 'p';
                    text = text[2..];
                    break;
            }
        }
        if (!text.IsEmpty) return false;
        if (afternoon is { } late)
        {
            if (hour > 12) return false;
            hour = late ? hour == 12 ? 12 : hour + 12 : hour == 12 ? 0 : hour;
        }
        long days;
        if (ofYear > 0)
        {
            days = IsoTemporal.DaysFromCivil(year, 1, 1) + ofYear - 1;
            if (ofYear == 366 && days == IsoTemporal.DaysFromCivil(year + 1, 1, 1)) return false;
        }
        else
        {
            if (CivilDay.TryOf(year, month, day, out int date)) days = date;
            // (The year 0, which that does not know.)
            else if (year > 0 || day > TemporalPatterns.DaysInMonth(year, month)) return false;
            else days = IsoTemporal.DaysFromCivil(year, month, day);
        }
        micros = (days * 86_400 + hour * 3600 + minute * 60 + second) * 1_000_000 + fraction;
        return true;
    }

    // As many digits as there are, up to `most`, one at least.
    private static bool Digits(ref ReadOnlySpan<byte> text, int most, out int value, out int count)
    {
        value = 0;
        for (count = 0; count < most && count < text.Length && text[count] is >= (byte)'0' and <= (byte)'9'; count++) value = value * 10 + text[count] - '0';
        text = text[count..];
        return count > 0;
    }

    // One of the names, or of their first three letters, in either case: its number from 1.
    private static bool Name(ref ReadOnlySpan<byte> text, byte[][] names, bool isShort, out int number)
    {
        for (number = 1; number <= names.Length; number++)
        {
            ReadOnlySpan<byte> name = isShort ? names[number - 1].AsSpan(0, 3) : names[number - 1];
            if (text.Length < name.Length || !Ascii.EqualsIgnoreCase(text[..name.Length], name)) continue;
            text = text[name.Length..];
            return true;
        }
        return false;
    }
}
