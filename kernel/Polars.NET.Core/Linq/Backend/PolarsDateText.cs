using System.Globalization;
using Polars.NET.Core.Helpers;

namespace Polars.NET.Core.Linq.Backend;

/// <summary>The engine's text of dates and times (strftime, chrono) for .NET custom formats (ScalarFunction.DtToText).</summary>
internal static class PolarsDateText
{
    /// <summary>
    /// A .NET custom date and time format of the culture named <paramref name="cultureName"/> as a strftime pattern,
    /// or null where the engine cannot write it as .NET does: a calendar other than the Gregorian one (th-TH's Buddhist
    /// era, fa-IR's Persian calendar), names (months, days, AM/PM) other than the invariant culture's English ones,
    /// fractions of a second of other than 3 or 6 digits, eras, time zones, one-letter years.
    /// </summary>
    public static string? TryStrftime(string format, string cultureName) =>
        CultureInfo.GetCultureInfo(cultureName).DateTimeFormat is { Calendar: GregorianCalendar } culture
            ? DateTimeFormatHelper.TryTranslate(format, culture, engineForms: false, out _)
            : null;
}
