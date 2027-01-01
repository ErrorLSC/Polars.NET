using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Text;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Binding;

// Functions of dates and times.
internal sealed partial class ExpressionBinder
{
    /// <summary>The register of a function of dates, times of day and instants, or one that gives them; of UUIDs and random values too. Null for another expression.</summary>
    private int? OfTime(ScalarExpr e, string node)
    {
        switch (e)
        {
            case ScalarExpr.Function { func.IsDtYear: true, args: [var time], returnType: LogicalType.Arrow { arrowType: Int32Type } } when TypeOf(time) is { } type && TemporalBlocks.HasYears(type):
                return Mapped(e, time, Int32Type.Default, node, (in block, scratch) => TemporalBlocks.Years(block, type, scratch));
            case ScalarExpr.Function { func: var f, args: [var time] } when PartOf(f) is { } part && TypeOf(time) is { } type && TemporalBlocks.HasPart(type, part)
                && TypeOf(e) is (Int8Type or Int16Type or Int32Type) and var counted && !(part is DatePart.OrdinalDay or DatePart.Millisecond && counted is Int8Type || part > DatePart.Millisecond && counted is not Int32Type):
                return Mapped(e, time, counted, node, (in block, scratch) => TemporalBlocks.Parts(block, type, part, StorageTypes.Of(counted), scratch));
            case ScalarExpr.Function { func: var f, args: var of } when PartOf(f) is not null && TypeOf(e) is Int64Type:
                return Bind(ScalarExpr.NewCast(ScalarExpr.NewFunction(f, of, LogicalTypes.Int32), LogicalTypes.Int64, false), node);
            // Guids and UUIDs: the same bytes in two orders.
            case ScalarExpr.Function { func: { IsUuidOfGuid: true } or { IsGuidOfUuid: true } or { IsGuidOrderKey: true }, args: [var guid] } f when TypeOf(guid) is { } own && (own is BinaryType or BinaryViewType || ArrowTypes.IsUuid(own)):
                return Mapped(e, guid, f.func.IsUuidOfGuid ? UuidType : BinaryViewType.Default, node, TextBlocks.GuidsTurned);
            case ScalarExpr.Function { func: ScalarFunction.GuidText { format: var written }, args: [var guid] } when TypeOf(guid) is BinaryType or BinaryViewType:
                return Mapped(e, ScalarExprOps.uuidOfGuid(guid), StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.UuidsShown(block, written, scratch, memo, wanted));
            case ScalarExpr.Function { func.IsRandomUuid: true }:
                return Made(e, UuidType, [], static target => new RandomUuidStep(target, ascends: false));
            case ScalarExpr.Function { func.IsAscendingUuid: true }:
                return Made(e, UuidType, [], static target => new RandomUuidStep(target, ascends: true));
            case ScalarExpr.Function { func.IsUuidVersion: true, args: [var uuid] } when TypeOf(uuid) is { } type && ArrowTypes.IsUuid(type):
                return Mapped(e, uuid, UInt32Type.Default, node, TextBlocks.UuidVersions, asksEntries: false);
            case ScalarExpr.Function { func.IsUuidTime: true, args: [var uuid], returnType: LogicalType.Arrow { arrowType: TimestampType { Unit: TimeUnit.Microsecond } instant } } when TypeOf(uuid) is { } type && ArrowTypes.IsUuid(type):
                return Mapped(e, uuid, instant, node, TextBlocks.UuidTimes, asksEntries: false);
            case ScalarExpr.Function { func.IsRandomNumber: true }:
                return Made(e, DoubleType.Default, [], static target => new RandomStep(target));
            case ScalarExpr.Function { func.IsDtTime: true, args: [var time] } when TypeOf(time) is TimestampType type && TemporalBlocks.HasYears(type) && TypeOf(e) is Time64Type { Unit: TimeUnit.Nanosecond } ofDay:
                return Mapped(e, time, ofDay, node, (in block, scratch) => TemporalBlocks.TimesOfDay(block, type, scratch));
            // A time of day in another unit: its count, multiplied or divided (none is below 0, and a day of nanoseconds fits).
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: TimeType to } } c when TypeOf(c.expr) is TimeType from && from.Unit != to.Unit:
            {
                long before = ArrowTypes.UnitsPerSecond(from.Unit), after = ArrowTypes.UnitsPerSecond(to.Unit);
                ScalarExpr count = ScalarExpr.NewCast(ScalarExpr.NewCast(c.expr, CountOf(from), false), LogicalTypes.Int64, false);
                ScalarExpr by = ScalarExpr.NewLiteral(LiteralValue.NewInt64(Math.Max(before, after) / Math.Min(before, after)));
                ScalarExpr counted = ScalarExpr.NewBinary(after > before ? BinaryOp.Multiply : BinaryOp.TruncatedDivide, count, by);
                return Bind(ScalarExpr.NewCast(ScalarExpr.NewCast(counted, CountOf(to), false), LogicalType.NewArrow(to), false), node);

                static LogicalType CountOf(TimeType type) => type is Time32Type ? LogicalTypes.Int32 : LogicalTypes.Int64;
            }
            case ScalarExpr.Function { func.IsDtDate: true, args: [var time] } when TypeOf(time) is TimestampType type && TemporalBlocks.HasYears(type) && TypeOf(e) is Date32Type:
                return Dated(time, type, strict: false);
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: Date32Type } } c when TypeOf(c.expr) is TimestampType type && TemporalBlocks.HasYears(type):
                return Dated(c.expr, type, c.isStrict);
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: TimestampType to } } c when TypeOf(c.expr) is Date32Type && TemporalBlocks.HasYears(to):
            {
                int dates = Bind(c.expr, node);
                if (dates == None) return None;
                // A strict cast fails on the rows of its branch; another one gives null.
                return Failing(e, to, [dates], c.isStrict, true, 0, node, (target, active, shown) => new MidnightStep(target, dates, to.Unit, active, shown));
            }
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: TimestampType to } } c when TypeOf(c.expr) is TimestampType from && from.Unit != to.Unit:
            {
                int times = Bind(c.expr, node);
                if (times == None) return None;
                // Only a finer unit may have no count for a time.
                return Failing(e, to, [times], c.isStrict, to.Unit > from.Unit, 0, node, (target, active, shown) => new TimeUnitStep(target, times, from.Unit, to.Unit, active, shown));
            }
            // A length of time in a coarser unit is cut toward zero, as the parts of a TimeSpan are.
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: DurationType to } } c when TypeOf(c.expr) is DurationType from && from.Unit != to.Unit:
            {
                if (from.Unit > to.Unit)
                {
                    ScalarExpr by = ScalarExpr.NewLiteral(LiteralValue.NewInt64(ArrowTypes.UnitsPerSecond(from.Unit) / ArrowTypes.UnitsPerSecond(to.Unit)));
                    return Bind(ScalarExpr.NewCast(ScalarExpr.NewBinary(BinaryOp.TruncatedDivide, ScalarExpr.NewCast(c.expr, LogicalTypes.Int64, false), by), c.targetType, false), node);
                }
                int lengths = Bind(c.expr, node);
                if (lengths == None) return None;
                return Failing(e, to, [lengths], c.isStrict, true, 0, node, (target, active, shown) => new TimeUnitStep(target, lengths, from.Unit, to.Unit, active, shown, isLength: true));
            }
            // (Instants are counted in UTC whatever zone their type names, and a time without one is taken for UTC's.)
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: TimestampType to } } c when TypeOf(c.expr) is TimestampType from && !ValueTypes.Same(from, to):
                return Mapped(e, c.expr, to, node, static (target, input) => new SameStorageStep(target, input));
            case ScalarExpr.Function { func: ScalarFunction.DtInZone { zone: var name }, args: [var instant], returnType: LogicalType.Arrow { arrowType: TimestampType { Unit: TimeUnit.Microsecond, Timezone: null or "" } wall } }
                when TypeOf(instant) is TimestampType { Timezone: not (null or "") } && TimeZoneOffsets.For(name) is { } zone:
                return name == "UTC" ? Bind(ScalarExpr.NewCast(instant, LogicalTypes.Datetime, false), node)
                    : Mapped(e, ScalarExpr.NewCast(instant, LogicalTypes.DatetimeUtc, false), wall, node, (in block, scratch) => TemporalBlocks.InZone(block, zone, toWall: true, scratch));
            case ScalarExpr.Function { func: ScalarFunction.DtFromZone { zone: var name }, args: [var time], returnType: LogicalType.Arrow { arrowType: TimestampType { Unit: TimeUnit.Microsecond, Timezone: "UTC" } utc } }
                when TypeOf(time) is TimestampType { Timezone: null or "" } && TimeZoneOffsets.For(name) is { } zone:
                return name == "UTC" ? Bind(ScalarExpr.NewCast(time, LogicalTypes.DatetimeUtc, false), node)
                    : Mapped(e, ScalarExpr.NewCast(time, LogicalTypes.Datetime, false), utc, node, (in block, scratch) => TemporalBlocks.InZone(block, zone, toWall: false, scratch));
            // A date is stored as its days, a time as its count: the same values under another type.
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: var to } } c when TypeOf(c.expr) is { } from
                && (from, to) is (Date32Type, Int32Type) or (Int32Type, Date32Type) or (Time32Type, Int32Type) or (Int32Type, Time32Type)
                    or (Time64Type or TimestampType or DurationType, Int64Type) or (Int64Type, Time64Type or TimestampType or DurationType):
                return Mapped(e, c.expr, to, node, static (target, input) => new SameStorageStep(target, input));
            // The months are a date's and fit 32 bits, or the query fails.
            case ScalarExpr.Function { func.IsDtOffsetMonths: true, args: [var moved, var months] } f when TypeOf(months) is Int64Type:
                return Bind(ScalarExpr.NewFunction(f.func, ListModule.OfArray([moved, ScalarExpr.NewCast(months, LogicalTypes.Int32, true)]), f.returnType), node);
            case ScalarExpr.Function { func.IsDtOffsetMonths: true, args: [var date, var months] } when TypeOf(date) is Date32Type && TypeOf(months) is Int32Type && TypeOf(e) is Date32Type:
            {
                int dates = Bind(date, node), by = Bind(months, node);
                if (dates == None || by == None) return None;
                return Made(e, Date32Type.Default, [dates, by], target => new OffsetMonthsStep(target, dates, by));
            }
            // Of a time: its day moved, and the time of day behind it.
            case ScalarExpr.Function { func.IsDtOffsetMonths: true, args: [var time, var months] } when TypeOf(time) is TimestampType moved && TemporalBlocks.HasYears(moved) && TypeOf(months) is Int32Type:
            {
                int times = Bind(time, node), by = Bind(months, node);
                if (times == None || by == None) return None;
                LogicalType stamp = LogicalType.NewArrow(moved);
                ScalarExpr date = ScalarExpr.NewCast(Name(times), LogicalTypes.Date, false);
                ScalarExpr offset = ScalarExpr.NewFunction(ScalarFunction.DtOffsetMonths, ListModule.OfArray([date, Name(by)]), LogicalTypes.Date);
                ScalarExpr ofDay = ScalarExpr.NewBinary(BinaryOp.Subtract, Count(Name(times)), Count(ScalarExpr.NewCast(date, stamp, false)));
                return Bind(ScalarExpr.NewCast(ScalarExpr.NewBinary(BinaryOp.Add, Count(ScalarExpr.NewCast(offset, stamp, false)), ofDay), stamp, false), node);

                static ScalarExpr Count(ScalarExpr time) => ScalarExpr.NewCast(time, LogicalTypes.Int64, false);
            }
            case ScalarExpr.Function { func: ScalarFunction.StrFTime { format: var written }, args: [var time] } when TypeOf(time) is TimestampType { Timezone: null or "" } shownTime:
            {
                TemporalFormat format = TemporalFormat.Compile(written, TemporalTarget.Naive);
                return Mapped(e, time, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.TimesShown(block, shownTime.Unit, format, scratch, memo, wanted));
            }
            // .NET's text of a date, a time, an instant (on the clocks of UTC) or a time of day, where its culture writes it as the invariant one does. (Of a date by a format of dates alone, which its midnight is written by as well.)
            case ScalarExpr.Function { func: ScalarFunction.DtToText { format: var written, culture: var culture }, args: [var time] } when TypeOf(time) is { } type && (type is TimeType || TemporalBlocks.HasYears(type)) && IsInvariant(written, culture):
            {
                TemporalFormat format;
                try
                {
                    format = TemporalFormat.CompileCustom(written, type switch
                    {
                        Date32Type => TemporalTarget.Date,
                        TimeType => TemporalTarget.Time,
                        TimestampType { Timezone: "UTC" } => TemporalTarget.Zoned,
                        _ => TemporalTarget.Naive,
                    });
                }
                catch (FormatException)
                {
                    return null;
                }
                // (A time of day is that of the day counts begin at.)
                (ScalarExpr counted, TimeUnit unit) = type switch
                {
                    Date32Type => (ScalarExpr.NewCast(time, LogicalTypes.Datetime, false), TimeUnit.Microsecond),
                    Time32Type => (ScalarExpr.NewCast(time, LogicalTypes.Time, false), TimeUnit.Nanosecond),
                    Time64Type ofDay => (time, ofDay.Unit),
                    _ => (time, ((TimestampType)type).Unit),
                };
                return Mapped(e, counted, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.TimesShown(block, unit, format, scratch, memo, wanted));
            }
            // Times and lengths of time. (What they are say the registers: the type the plan gives the time between two times is that of a time.)
            case ScalarExpr.Binary { op: { IsAdd: true } or { IsSubtract: true } } b when TypeOf(b.left) is TimestampType or DurationType && TypeOf(b.right) is TimestampType or DurationType:
            {
                int left = Bind(b.left, node), right = Bind(b.right, node);
                if (left == None || right == None) return None;
                // In the unit of both; of two units in microseconds, those of .NET's values here.
                if (UnitOf(left) != UnitOf(right) && ((left = InMicroseconds(left)) == None || (right = InMicroseconds(right)) == None)) return None;
                TimeUnit unit = UnitOf(left);
                if (TypeOf(right) is TimestampType)
                {
                    if (!b.op.IsSubtract || TypeOf(left) is not TimestampType) return null;
                    ScalarExpr length = ScalarExpr.NewBinary(BinaryOp.Subtract, ScalarExpr.NewCast(Name(left), LogicalTypes.Int64, false), ScalarExpr.NewCast(Name(right), LogicalTypes.Int64, false));
                    return Bind(ScalarExpr.NewCast(length, LogicalType.NewArrow(DurationType.FromTimeUnit(unit)), false), node);
                }
                return Moved(left, right, b.op.IsSubtract);
            }
            case ScalarExpr.Unary { op.IsNegate: true } negated when TypeOf(negated.expr) is TimestampType or DurationType:
            {
                int length = Bind(negated.expr, node);
                if (length == None) return None;
                if (TypeOf(length) is not DurationType type) return null;
                int zero = Bind(ScalarExpr.NewCast(ScalarExpr.NewLiteral(LiteralValue.NewInt64(0)), LogicalType.NewArrow(type), false), node);
                return zero == None ? None : Moved(zero, length, isLess: true);
            }
            case ScalarExpr.Function { func: ScalarFunction.StrPTime { format: var written }, args: [var text] } when IsText(text):
            {
                TimeReader reader = TimeReader.Compile(written);
                return Mapped(e, text, ((LogicalType.Arrow)LogicalTypes.Datetime).arrowType, node, (in block, scratch, memo, wanted) => TextBlocks.TimesOf(block, reader, scratch, memo, wanted));
            }
            case ScalarExpr.Function { func.IsDtFromParts: true, args: [var year, var month, var day] } when TypeOf(year) is Int32Type && TypeOf(month) is Int32Type && TypeOf(day) is Int32Type:
            {
                int y = Bind(year, node), m = Bind(month, node), d = Bind(day, node);
                if (y == None || m == None || d == None) return None;
                return Made(e, Date32Type.Default, [y, m, d], target => new DateOfPartsStep(target, y, m, d));
            }
            default:
                return null;
        }

        // Whether a culture writes what a custom format asks for as the invariant one does.
        static bool IsInvariant(string format, string culture)
        {
            if (culture.Length == 0) return true;
            System.Globalization.DateTimeFormatInfo own = System.Globalization.CultureInfo.GetCultureInfo(culture).DateTimeFormat, plain = System.Globalization.CultureInfo.InvariantCulture.DateTimeFormat;
            return own.Calendar is System.Globalization.GregorianCalendar && !format.Contains('g')
                && (!format.Contains("ddd") || own.DayNames.SequenceEqual(plain.DayNames) && own.AbbreviatedDayNames.SequenceEqual(plain.AbbreviatedDayNames))
                && (!format.Contains("MMM") || own.MonthNames.SequenceEqual(plain.MonthNames) && own.AbbreviatedMonthNames.SequenceEqual(plain.AbbreviatedMonthNames)
                    && own.MonthGenitiveNames.SequenceEqual(plain.MonthGenitiveNames) && own.AbbreviatedMonthGenitiveNames.SequenceEqual(plain.AbbreviatedMonthGenitiveNames))
                && (!format.Contains('t') || own.AMDesignator == plain.AMDesignator && own.PMDesignator == plain.PMDesignator)
                && (!format.Contains('/') || own.DateSeparator == plain.DateSeparator) && (!format.Contains(':') || own.TimeSeparator == plain.TimeSeparator);
        }

        static DatePart? PartOf(ScalarFunction f) => f switch
        {
            { IsDtMonth: true } => DatePart.Month,
            { IsDtDay: true } => DatePart.Day,
            { IsDtOrdinalDay: true } => DatePart.OrdinalDay,
            { IsDtWeekday: true } => DatePart.Weekday,
            { IsDtHour: true } => DatePart.Hour,
            { IsDtMinute: true } => DatePart.Minute,
            { IsDtSecond: true } => DatePart.Second,
            { IsDtMillisecond: true } => DatePart.Millisecond,
            { IsDtMicrosecond: true } => DatePart.Microsecond,
            { IsDtNanosecond: true } => DatePart.Nanosecond,
            _ => null,
        };

        TimeUnit UnitOf(int register) => TypeOf(register) is TimestampType time ? time.Unit : ((DurationType)TypeOf(register)).Unit;

        int InMicroseconds(int register) => UnitOf(register) == TimeUnit.Microsecond ? register
            : Bind(ScalarExpr.NewCast(Name(register), LogicalType.NewArrow(TypeOf(register) is TimestampType time ? new TimestampType(TimeUnit.Microsecond, time.Timezone) : DurationType.Microsecond), false), node);

        // A time or a length of time moved by a length of its unit: null beyond what .NET's type holds, where .NET throws.
        int Moved(int times, int lengths, bool isLess)
        {
            IArrowType type = TypeOf(times);
            return Made(e, type, [times, lengths], target => new MovedTimeStep(target, times, lengths, isLess, TemporalBlocks.DotNetRange(type)));
        }

        // The dates of times: only those in seconds or milliseconds reach days that no date counts, which fail a strict cast on the rows of its branch and are null otherwise.
        int Dated(ScalarExpr time, TimestampType type, bool strict)
        {
            int times = Bind(time, node);
            if (times == None) return None;
            return Failing(e, Date32Type.Default, [times], strict, type.Unit is TimeUnit.Second or TimeUnit.Millisecond, 0, node, (target, active, shown) => new DateStep(target, times, type, active, shown));
        }
    }
}
