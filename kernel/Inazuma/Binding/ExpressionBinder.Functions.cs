using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Text;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Binding;

// Functions of dates and strings, and conversions, that no program of the readers has: a step each.
internal sealed partial class ExpressionBinder
{
    /// <summary>The register of such a function; null for another expression, or operands it does not take.</summary>
    private int? Function(ScalarExpr e, string node)
    {
        switch (e)
        {
            case ScalarExpr.Function { func.IsDtYear: true, args: [var time], returnType: LogicalType.Arrow { arrowType: Int32Type } } when TypeOf(time) is { } type && TemporalBlocks.HasYears(type):
                return Mapped(e, time, Int32Type.Default, node, (target, input) => new YearStep(target, input, type));
            case ScalarExpr.Function { func: var f, args: [var time] } when PartOf(f) is { } part && TypeOf(time) is { } type && TemporalBlocks.HasPart(type, part)
                && TypeOf(e) is (Int8Type or Int16Type or Int32Type) and var counted && !(part == DatePart.OrdinalDay && counted is Int8Type):
                return Mapped(e, time, counted, node, (target, input) => new DatePartStep(target, input, type, part, StorageTypes.Of(counted)));
            // Guids and UUIDs: the same bytes in two orders.
            case ScalarExpr.Function { func: { IsUuidOfGuid: true } or { IsGuidOfUuid: true } or { IsGuidOrderKey: true }, args: [var guid] } f when TypeOf(guid) is { } own && (own is BinaryType or BinaryViewType || ArrowTypes.IsUuid(own)):
                return Mapped(e, guid, f.func.IsUuidOfGuid ? UuidType : BinaryViewType.Default, node, static (target, input) => new GuidTurnStep(target, input));
            case ScalarExpr.Function { func: ScalarFunction.GuidText { format: var written }, args: [var guid] } when TypeOf(guid) is BinaryType or BinaryViewType:
                return Mapped(e, ScalarExprOps.uuidOfGuid(guid), StringViewType.Default, node, (target, input) => new UuidTextStep(target, input, written));
            case ScalarExpr.Function { func.IsRandomUuid: true }:
                return Made(e, UuidType, [], static target => new RandomUuidStep(target));
            case ScalarExpr.Function { func.IsRandomNumber: true }:
                return Made(e, DoubleType.Default, [], static target => new RandomStep(target));
            case ScalarExpr.Function { func.IsDtTime: true, args: [var time] } when TypeOf(time) is TimestampType type && TemporalBlocks.HasYears(type) && TypeOf(e) is Time64Type { Unit: TimeUnit.Nanosecond } ofDay:
                return Mapped(e, time, ofDay, node, (target, input) => new TimeOfDayStep(target, input, type));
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
            // (Instants are counted in UTC whatever zone their type names, and a time without one is taken for UTC's.)
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: TimestampType to } } c when TypeOf(c.expr) is TimestampType from && !ValueTypes.Same(from, to):
                return Mapped(e, c.expr, to, node, static (target, input) => new SameStorageStep(target, input));
            case ScalarExpr.Function { func: ScalarFunction.DtInZone { zone: var name }, args: [var instant], returnType: LogicalType.Arrow { arrowType: TimestampType { Unit: TimeUnit.Microsecond, Timezone: null or "" } wall } }
                when TypeOf(instant) is TimestampType { Timezone: not (null or "") } && TimeZoneOffsets.For(name) is { } zone:
                return name == "UTC" ? Bind(ScalarExpr.NewCast(instant, LogicalTypes.Datetime, false), node)
                    : Mapped(e, ScalarExpr.NewCast(instant, LogicalTypes.DatetimeUtc, false), wall, node, (target, input) => new ZoneStep(target, input, zone, toWall: true));
            case ScalarExpr.Function { func: ScalarFunction.DtFromZone { zone: var name }, args: [var time], returnType: LogicalType.Arrow { arrowType: TimestampType { Unit: TimeUnit.Microsecond, Timezone: "UTC" } utc } }
                when TypeOf(time) is TimestampType { Timezone: null or "" } && TimeZoneOffsets.For(name) is { } zone:
                return name == "UTC" ? Bind(ScalarExpr.NewCast(time, LogicalTypes.DatetimeUtc, false), node)
                    : Mapped(e, ScalarExpr.NewCast(time, LogicalTypes.Datetime, false), utc, node, (target, input) => new ZoneStep(target, input, zone, toWall: false));
            // A date is stored as its days, a time as its count: the same values under another type.
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: var to } } c when TypeOf(c.expr) is { } from
                && (from, to) is (Date32Type, Int32Type) or (Int32Type, Date32Type) or (Time32Type, Int32Type) or (Int32Type, Time32Type)
                    or (Time64Type or TimestampType or DurationType, Int64Type) or (Int64Type, Time64Type or TimestampType or DurationType):
                return Mapped(e, c.expr, to, node, static (target, input) => new SameStorageStep(target, input));
            case ScalarExpr.Function { func.IsDtOffsetMonths: true, args: [var date, var months] } when TypeOf(date) is Date32Type && TypeOf(months) is Int32Type && TypeOf(e) is Date32Type:
            {
                int dates = Bind(date, node), by = Bind(months, node);
                if (dates == None || by == None) return None;
                return Made(e, Date32Type.Default, [dates, by], target => new OffsetMonthsStep(target, dates, by));
            }
            // Of a time: its day moved, and the time of day behind it.
            case ScalarExpr.Function { func.IsDtOffsetMonths: true, args: [var time, var months] } when TypeOf(time) is TimestampType { Timezone: null or "" } moved && TemporalBlocks.HasYears(moved) && TypeOf(months) is Int32Type:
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
                return Mapped(e, time, StringViewType.Default, node, (target, input) => new TimeTextStep(target, input, shownTime.Unit, format));
            }
            // .NET's text of a date or a time, where its culture writes it as the invariant one does. (Of a date by a format of dates alone, which its midnight is written by as well.)
            case ScalarExpr.Function { func: ScalarFunction.DtToText { format: var written, culture: var culture }, args: [var time] } when TypeOf(time) is Date32Type or TimestampType { Timezone: null or "" } && IsInvariant(written, culture):
            {
                bool isDate = TypeOf(time) is Date32Type;
                TemporalFormat format;
                try
                {
                    format = TemporalFormat.Compile(written, isDate ? TemporalTarget.Date : TemporalTarget.Naive);
                }
                catch (FormatException)
                {
                    return null;
                }
                TimeUnit unit = TypeOf(time) is TimestampType stamped ? stamped.Unit : TimeUnit.Microsecond;
                return Mapped(e, isDate ? ScalarExpr.NewCast(time, LogicalTypes.Datetime, false) : time, StringViewType.Default, node, (target, input) => new TimeTextStep(target, input, unit, format));
            }
            // The time between two times, in the unit of both.
            case ScalarExpr.Binary { op.IsSubtract: true } between when TypeOf(between.left) is TimestampType later && TypeOf(between.right) is TimestampType earlier && later.Unit == earlier.Unit:
            {
                ScalarExpr length = ScalarExpr.NewBinary(BinaryOp.Subtract, ScalarExpr.NewCast(between.left, LogicalTypes.Int64, false), ScalarExpr.NewCast(between.right, LogicalTypes.Int64, false));
                return Bind(ScalarExpr.NewCast(length, LogicalType.NewArrow(DurationType.FromTimeUnit(later.Unit)), false), node);
            }
            case ScalarExpr.Function { func: ScalarFunction.StrPTime { format: var written }, args: [var text] } when IsText(text):
            {
                TimeReader reader = TimeReader.Compile(written);
                return Mapped(e, text, ((LogicalType.Arrow)LogicalTypes.Datetime).arrowType, node, (target, input) => new TimeReadStep(target, input, reader));
            }
            case ScalarExpr.Function { func.IsDtFromParts: true, args: [var year, var month, var day] } when TypeOf(year) is Int32Type && TypeOf(month) is Int32Type && TypeOf(day) is Int32Type:
            {
                int y = Bind(year, node), m = Bind(month, node), d = Bind(day, node);
                if (y == None || m == None || d == None) return None;
                return Made(e, Date32Type.Default, [y, m, d], target => new DateOfPartsStep(target, y, m, d));
            }
            case ScalarExpr.Function { func: ScalarFunction.RequirePresent { message: var message }, args: var all } when IsTrue(all.Last()):
            {
                int value = Bind(all.Head, node);
                int[] shown = [.. all.Skip(1).SkipLast(1).Select(s => Bind(s, node))];
                if (value == None || shown.Contains(None)) return None;
                // On a row of another branch the value stands for nothing.
                int target = Add(_registers[value].Type, e, _guard ?? Under([value]), _registers[value].Digits);
                Steps.Add(new PresentStep(target, value, shown, message, Active(node)));
                return target;
            }
            case ScalarExpr.Binary { op.IsFloorDivide: true, right: ScalarExpr.Literal divisor } divided when Whole(divisor) is { } by and > 1 && TypeOf(divided.left) is (Int64Type or Int32Type) and { } whole
                && TypeOf(divisor) is { } same && ValueTypes.Same(whole, same):
                return Mapped(e, divided.left, whole, node, (target, input) => new FloorDivideStep(target, input, by, whole is Int64Type));
            // The whole number at or below a quotient of integers: the quotient towards zero, one less where something is left over and the signs differ.
            case ScalarExpr.Binary { op.IsFloorDivide: true } divided when TypeOf(divided.left) is IntegerType whole && TypeOf(divided.right) is { } by && ValueTypes.Same(whole, by):
            {
                int x = Bind(divided.left, node), y = Bind(divided.right, node);
                if (x == None || y == None) return None;
                ScalarExpr quotient = ScalarExpr.NewBinary(BinaryOp.TruncatedDivide, Name(x), Name(y));
                if (!whole.IsSigned) return Bind(quotient, node);
                ScalarExpr zero = ScalarExpr.NewCast(ScalarExpr.NewLiteral(LiteralValue.NewInt32(0)), LogicalType.NewArrow(whole), false), one = ScalarExpr.NewCast(ScalarExpr.NewLiteral(LiteralValue.NewInt32(1)), LogicalType.NewArrow(whole), false);
                ScalarExpr rest = ScalarExpr.NewBinary(BinaryOp.Modulo, Name(x), Name(y));
                ScalarExpr below = ScalarExpr.NewBinary(BinaryOp.Or,
                    ScalarExpr.NewBinary(BinaryOp.And, ScalarExpr.NewBinary(BinaryOp.Lt, rest, zero), ScalarExpr.NewBinary(BinaryOp.Gt, Name(y), zero)),
                    ScalarExpr.NewBinary(BinaryOp.And, ScalarExpr.NewBinary(BinaryOp.Gt, rest, zero), ScalarExpr.NewBinary(BinaryOp.Lt, Name(y), zero)));
                return Bind(ScalarExpr.NewConditional(below, ScalarExpr.NewBinary(BinaryOp.Subtract, quotient, one), quotient), node);
            }
            case ScalarExpr.Function { func.IsSlice: true, args: [var text, ScalarExpr.Literal start, ScalarExpr.Literal count] } // without a count (null) to the end
                when IsText(text) && Whole(start) is { } from and >= 0 && (count.value is LiteralValue.Null ? long.MaxValue : Whole(count)) is { } length and >= 0:
                return Mapped(e, text, TypeOf(text)!, node, (target, input) => new SubstringStep(target, input, from, length));
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: (IntegerType or FloatType or DoubleType) and var number } } c when TypeOf(c.expr) is BooleanType:
                return Mapped(e, c.expr, number, node, (target, input) => new BooleanCastStep(target, input, number));
            // Values as text, and text as values: a text that is none fails a checked cast on the rows of its branch, and is null otherwise.
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: StringType or StringViewType } } c when TypeOf(c.expr) is { } shown && TextBlocks.Shows(shown):
                return Mapped(e, c.expr, StringViewType.Default, node, (target, input) => new TextOfStep(target, input, shown));
            // (A date or a time is read from text without the space around it, also where no pass made the cast a function.)
            case ScalarExpr.Cast { isStrict: false, targetType: LogicalType.Arrow { arrowType: var read } } c when IsText(c.expr) && TextBlocks.Reads(read):
                return Read(e, read is Date32Type or TimeType or TimestampType ? Trimmed(c.expr) : c.expr, read, strict: false, node);
            case ScalarExpr.Function { func.IsStrIsoTemporal: true, args: [var text], returnType: LogicalType.Arrow { arrowType: (Date32Type or TimeType or TimestampType) and var read } } when IsText(text) && TextBlocks.Reads(read):
                return Read(e, Trimmed(text), read, strict: false, node);
            case ScalarExpr.Function { func.IsCheckedCast: true, args: [var text, var guard], returnType: LogicalType.Arrow { arrowType: var read } } when IsTrue(guard) && IsText(text) && TextBlocks.Reads(read):
                return Read(e, text, read, strict: true, node);
            case ScalarExpr.Function { func.IsStrToInteger: true, args: [var text, ScalarExpr.Literal ten], returnType: LogicalType.Arrow { arrowType: IntegerType whole } } when IsText(text) && Whole(ten) is 10:
                return Mapped(e, text, whole, node, (target, input) => new DigitsStep(target, input, whole));
            case ScalarExpr.Function { func: { IsToUpper: true } or { IsToLower: true } } f when f.args is [var text] && IsText(text):
                return Mapped(e, text, TypeOf(text)!, node, (target, input) => new CaseStep(target, input, f.func.IsToLower ? TextCase.Lower : TextCase.Upper));
            case ScalarExpr.Function { func: { IsStrip: true } or { IsStripStart: true } or { IsStripEnd: true }, args: [var text, ScalarExpr.Literal { value: (LiteralValue.String or LiteralValue.Null) and var set }] } f when IsText(text):
                return Mapped(e, text, TypeOf(text)!, node, (target, input) => new StripStep(target, input, (set as LiteralValue.String)?.Item, !f.func.IsStripEnd, !f.func.IsStripStart));
            case ScalarExpr.Function { func: { IsLenChars: true } or { IsLenBytes: true } } f when f.args is [var text] && (IsText(text) || f.func.IsLenBytes && IsBinary(text)) && TypeOf(e) is UInt32Type:
                return Mapped(e, text, UInt32Type.Default, node, (target, input) => new TextLengthStep(target, input, f.func.IsLenBytes));
            case ScalarExpr.Function { func.IsReverse: true, args: [var text] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, (target, input) => new ReverseStep(target, input));
            // No pattern: the bytes searched for as they are.
            case ScalarExpr.Function { func.IsReplaceAll: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: { Length: > 0 } search } }, ScalarExpr.Literal { value: LiteralValue.String { Item: var replacement } }, ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } }] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, (target, input) => new ReplaceStep(target, input, System.Text.Encoding.UTF8.GetBytes(search), System.Text.Encoding.UTF8.GetBytes(replacement)));
            case ScalarExpr.Function { func: { IsPadStart: true } or { IsPadEnd: true }, args: [var text, ScalarExpr.Literal count, ScalarExpr.Literal { value: LiteralValue.String { Item: var pad } }] } f
                when IsText(text) && Whole(count) is >= 0 and <= int.MaxValue and var length && pad.EnumerateRunes().Count() == 1:
                return Mapped(e, text, StringViewType.Default, node, (target, input) => new FillStep(target, input, -1, (int)length, f.func.IsPadStart ? TextAlign.End : TextAlign.Start, System.Text.Encoding.UTF8.GetBytes(pad)));
            case ScalarExpr.Function { func.IsStrPosition: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var search } }] } when IsText(text) && TypeOf(e) is Int64Type:
                return Mapped(e, text, Int64Type.Default, node, (target, input) => new PositionStep(target, input, System.Text.Encoding.UTF8.GetBytes(search)));
            // What changes from row to row, and is looked for as it is.
            case ScalarExpr.Function { func.IsStrPosition: true, args: [var text, var search] } when TypeOf(e) is Int64Type:
                return Searched(text, search, TextSearch.Position, Int64Type.Default);
            case ScalarExpr.Function { func.IsStrFind: true, args: [var text, var search, var plain] } when IsTrue(plain) && TypeOf(e) is Int64Type:
                return Searched(text, search, TextSearch.Find, Int64Type.Default);
            case ScalarExpr.Function { func.IsStrContains: true, args: [var text, var search, var plain] } when IsTrue(plain):
                return Searched(text, search, TextSearch.Contains, BooleanType.Default);
            case ScalarExpr.Function { func: { IsStartsWith: true } or { IsEndsWith: true }, args: [var text, var search] } f:
                return Searched(text, search, f.func.IsStartsWith ? TextSearch.StartsWith : TextSearch.EndsWith, BooleanType.Default);
            case ScalarExpr.Binary { op: { IsStartsWith: true } or { IsEndsWith: true } } b:
                return Searched(b.left, b.right, b.op.IsStartsWith ? TextSearch.StartsWith : TextSearch.EndsWith, BooleanType.Default);
            case ScalarExpr.Function { func.IsSlice: true, args: [var text, var start, var count] } when IsText(text) && TypeOf(start) is IntegerType && TypeOf(count) is IntegerType or NullType:
            {
                // (Without a count to the end: a null written out is none, one of a row makes the row null.)
                bool toEnd = count is ScalarExpr.Literal { value: LiteralValue.Null };
                int texts = Bind(text, node), starts = Bind(Wide(start), node), counts = toEnd ? -1 : Bind(Wide(count), node);
                if (texts == None || starts == None || counts == None && !toEnd) return None;
                return Made(e, StringViewType.Default, toEnd ? [texts, starts] : [texts, starts, counts], target => new RangeStep(target, texts, starts, toEnd ? -1 : counts));
            }
            case ScalarExpr.Function { func.IsReplaceAll: true, args: [var text, var search, var replacement, var plain] } when IsTrue(plain) && IsText(text) && IsText(search) && IsText(replacement):
                return ByRow([text, search, replacement], static (inputs, scratch, room) => TextBlocks.Replaced(inputs[0], inputs[1], inputs[2], scratch, room));
            case ScalarExpr.Function { func.IsStrRepeat: true, args: [var text, var times] } when IsText(text) && TypeOf(times) is Int64Type:
                return ByRow([text, times], static (inputs, scratch, room) => TextBlocks.Repeated(inputs[0], inputs[1], scratch, room));
            case ScalarExpr.Function { func.IsStrTranslate: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var from } }, ScalarExpr.Literal { value: LiteralValue.String { Item: var to } }] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, (target, input) => new TranslateStep(target, input, from, to));
            // Bytes: a text's are its own in UTF-8, stored as they are; a binary is the text it is in UTF-8, or null.
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: BinaryType or BinaryViewType } } c when IsText(c.expr):
                return Mapped(e, c.expr, BinaryViewType.Default, node, static (target, input) => new SameStorageStep(target, input));
            case ScalarExpr.Cast { isStrict: false, targetType: LogicalType.Arrow { arrowType: StringType or StringViewType } } c when IsBinary(c.expr):
                return Mapped(e, c.expr, StringViewType.Default, node, static (target, input) => new TextOfBytesStep(target, input));
            case ScalarExpr.Function { func: ScalarFunction.Digest { algorithm: var algorithm }, args: [var bytes] } when IsBinary(bytes):
                return Mapped(e, bytes, BinaryViewType.Default, node, (target, input) => new DigestStep(target, input, algorithm.IsMd5 ? DigestKind.Md5 : algorithm.IsSha1 ? DigestKind.Sha1 : DigestKind.Sha256));
            case ScalarExpr.Function { func.IsToUpper: true, args: [ScalarExpr.Function { func.IsHexEncode: true, args: [var bytes] }] } when IsBinary(bytes):
                return Mapped(e, bytes, StringViewType.Default, node, static (target, input) => new BytesTextStep(target, input, BytesText.HexUpper));
            case ScalarExpr.Function { func: { IsHexEncode: true } or { IsBase64Encode: true }, args: [var bytes] } f when IsBinary(bytes):
                return Mapped(e, bytes, StringViewType.Default, node, (target, input) => new BytesTextStep(target, input, f.func.IsHexEncode ? BytesText.HexLower : BytesText.Base64));
            case ScalarExpr.Function { func: { IsHexDecode: true } or { IsBase64Decode: true }, args: [var text] } f when IsText(text):
                return Mapped(e, text, BinaryViewType.Default, node, (target, input) => new BytesReadStep(target, input, f.func.IsBase64Decode));
            case ScalarExpr.Function { func: ScalarFunction.IntegerHex { upper: var upper }, args: [var number] } when TypeOf(number) is IntegerType shownHex:
                return Mapped(e, number, StringViewType.Default, node, (target, input) => new IntegerHexStep(target, input, StorageTypes.Of(shownHex), upper));
            case ScalarExpr.Function { func: ScalarFunction.FormattedText { format: var filled }, args: [var text] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, (target, input) => new FillStep(target, input, filled.Precision?.Value ?? -1, filled.Width, NumberFormats.AlignOf(filled), System.Text.Encoding.UTF8.GetBytes(filled.Fill)));
            case ScalarExpr.Function { func: ScalarFunction.FormattedText { format: var format }, args: [var number] } when TypeOf(number) is { } numbers && TextBlocks.Formats(numbers):
                return Mapped(e, number, StringViewType.Default, node, (target, input) => new FormatStep(target, input, numbers, NumberFormats.Of(format)));
            // .NET's formats F and N.
            case ScalarExpr.Function { func: ScalarFunction.FixedText @fixed, args: [var number] } when TypeOf(number) is (FloatType or DoubleType or Decimal128Type) and var numbers && TextBlocks.Formats(numbers) && @fixed.digits <= NumberFormat.MaxPrecision:
                return Mapped(e, number, StringViewType.Default, node, (target, input) => new FormatStep(target, input, numbers, NumberFormats.Of(@fixed)));
            case ScalarExpr.Function { func.IsToTitlecase: true, args: [var text] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, static (target, input) => new TitleStep(target, input));
            case ScalarExpr.Function { func.IsEditDistance: true, args: [ScalarExpr.Literal { value: LiteralValue.String { Item: var other } }, var text] } when IsText(text):
                return Mapped(e, text, Int64Type.Default, node, (target, input) => new DistanceStep(target, input, System.Text.Encoding.UTF8.GetBytes(other)));
            case ScalarExpr.Function { func.IsEditDistance: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var other } }] } when IsText(text):
                return Mapped(e, text, Int64Type.Default, node, (target, input) => new DistanceStep(target, input, System.Text.Encoding.UTF8.GetBytes(other)));
            case ScalarExpr.Function { func.IsEditDistance: true, args: [var first, var second] } when IsText(first) && IsText(second):
            {
                int x = Bind(first, node), y = Bind(second, node);
                return x == None || y == None ? None : Made(e, Int64Type.Default, [x, y], target => new DistanceByRowStep(target, x, y));
            }
            case ScalarExpr.Function { func.IsHashValues: true, args: { IsEmpty: false } hashed } when hashed.All(v => TypeOf(v) is { } type && HashBlocks.Takes(StorageOf(type))):
            {
                int[] inputs = [.. hashed.Select(v => Bind(v, node))];
                if (inputs.Contains(None)) return None;
                // (Of a null it is a number too.)
                int target = Add(UInt64Type.Default, e, Under(inputs));
                Steps.Add(new HashStep(target, inputs, [.. hashed.Select(v => StorageOf(TypeOf(v)!))]));
                return target;
            }
            case ScalarExpr.Function { func.IsCodePoint: true, args: [var text] } when IsText(text):
                return Mapped(e, text, Int32Type.Default, node, static (target, input) => new CodePointStep(target, input, toText: false));
            case ScalarExpr.Function { func.IsTextOfCodePoint: true, args: [var code] } when TypeOf(code) is Int64Type:
                return Mapped(e, code, StringViewType.Default, node, static (target, input) => new CodePointStep(target, input, toText: true));
            case ScalarExpr.Function { func: ScalarFunction.Normalize or ScalarFunction.IsNormalized } unnormalized when !TextNormalizer.IsAvailable:
                // (Without ICU .NET gives every text back as it is, and says it is normalized: wrong rows without a word.)
                Note($"{node}: {ExactExpressions.Text(Shown(unnormalized))}: .NET cannot normalize text here, for it runs without ICU. Turn InvariantGlobalization off (in the project file, or DOTNET_SYSTEM_GLOBALIZATION_INVARIANT=0) and install ICU (libicu; icu-libs on Alpine)");
                return None;
            case ScalarExpr.Function { func: ScalarFunction.Normalize { form: var form }, args: [var text] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, (target, input) => new NormalizeStep(target, input, form));
            case ScalarExpr.Function { func: ScalarFunction.IsNormalized { form: var form }, args: [var text] } when IsText(text):
                return Mapped(e, text, BooleanType.Default, node, (target, input) => new IsNormalizedStep(target, input, form));
            case ScalarExpr.Function { func.IsFoldOrdinal: true, args: [var text] } when IsText(text):
                return Mapped(e, text, TypeOf(text)!, node, static (target, input) => new CaseStep(target, input, TextCase.Folded));
            case ScalarExpr.Function { func: { IsCompareOrdinal: true } or { IsCompareOrdinalIgnoreCase: true }, args: [var first, var second] } f when IsText(first) && IsText(second):
            {
                int x = Bind(first, node), y = Bind(second, node);
                if (x == None || y == None) return None;
                // (Of a null it is a number too.)
                int target = Add(Int32Type.Default, e, Under([x, y]));
                Steps.Add(new CompareTextStep(target, x, y, f.func.IsCompareOrdinalIgnoreCase));
                return target;
            }
            // .NET's conversion of a floating number: towards zero, and no farther than the type goes.
            case ScalarExpr.Cast { isStrict: false, targetType: LogicalType.Arrow { arrowType: IntegerType whole } } c when TypeOf(c.expr) is (FloatType or DoubleType) and var number:
                return Mapped(e, c.expr, whole, node, (target, input) => new SaturatingCastStep(target, input, number, whole));
            case ScalarExpr.Function { func.IsSplitPart: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: { Length: > 0 } separator } }, ScalarExpr.Literal number] } when IsText(text) && Whole(number) is >= 1 and var part:
                return Mapped(e, text, TypeOf(text)!, node, (target, input) => new SplitPartStep(target, input, System.Text.Encoding.UTF8.GetBytes(separator), part));
            case ScalarExpr.Function { func: { IsSplitPart: true } or { IsSubstringIndex: true }, args: [var text, var separator, var number] } f when IsText(text) && IsText(separator) && TypeOf(number) is IntegerType:
            {
                bool upTo = f.func.IsSubstringIndex;
                return ByRow([text, separator, Wide(number)], (inputs, scratch, _) => TextBlocks.Parts(inputs[0], inputs[1], inputs[2], upTo, scratch));
            }
            case ScalarExpr.Function { func.IsStrSplit: true, args: [var text, var separator, var plain] } when IsTrue(plain) && IsText(text) && IsText(separator):
            {
                int texts = Bind(text, node), separators = Bind(separator, node);
                return texts == None || separators == None ? None : Made(e, s_texts, [texts, separators], target => new SplitStep(target, texts, separators));
            }
            // LIKE with any one character somewhere; without one it is a test of its pieces (FilterLowering).
            case ScalarExpr.Binary { op.IsRegexMatch: true, right: ScalarExpr.Literal { value: LiteralValue.String { Item: var shape } } } like when IsText(like.left) && FilterLowering.likeRuns(shape)?.Value is { } runs:
            {
                LikePattern whole = new(runs.Select(static run => run.Select(static piece => piece?.Value)));
                return Mapped(e, like.left, BooleanType.Default, node, (target, input) => new LikeStep(target, input, whole));
            }
            // Patterns, those of .NET.
            case ScalarExpr.Function { func.IsStrContains: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var pattern } }, ScalarExpr.Literal { value: LiteralValue.Bool { Item: false } }] }:
                return Matched(text, pattern, PatternUse.Test, BooleanType.Default);
            case ScalarExpr.Function { func.IsStrCountMatches: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var pattern } }, ScalarExpr.Literal { value: LiteralValue.Bool { Item: var isPlain } }] }:
                return Matched(text, isPlain ? System.Text.RegularExpressions.Regex.Escape(pattern) : pattern, PatternUse.Count, UInt32Type.Default);
            case ScalarExpr.Function { func.IsStrExtract: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var pattern } }, ScalarExpr.Literal { value: LiteralValue.Int32 { Item: var group } }] }:
                return Matched(text, pattern, PatternUse.First, StringViewType.Default, _ => group);
            case ScalarExpr.Function { func.IsStructFieldByName: true, args: [ScalarExpr.Function { func.IsStrExtractGroups: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var pattern } }] }, ScalarExpr.Literal { value: LiteralValue.String { Item: var name } }] }:
                return Matched(text, pattern, PatternUse.First, StringViewType.Default, p => p.GroupOf(name));
            case ScalarExpr.Function { func.IsStrExtractAll: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var pattern } }] }:
                return Matched(text, pattern, PatternUse.All, s_texts);
            case ScalarExpr.Function { func.IsStrExtractAll: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var pattern } }, ScalarExpr.Literal { value: LiteralValue.Int32 { Item: var group } }] }:
                return Matched(text, pattern, PatternUse.All, s_texts, _ => group);
            case ScalarExpr.Function { func.IsStrSplit: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var pattern } }, ScalarExpr.Literal { value: LiteralValue.Bool { Item: false } }] }:
                return Matched(text, pattern, PatternUse.Between, s_texts);
            case ScalarExpr.Function { func: { IsReplaceAll: true } or { IsReplace: true }, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var pattern } }, ScalarExpr.Literal { value: LiteralValue.String { Item: var replacement } }, ScalarExpr.Literal last] } f
                when IsText(text) && (f.func.IsReplaceAll ? last.value is LiteralValue.Bool { Item: false } : Whole(last) is >= -1) && PatternOf(pattern) is { } replaced:
            {
                int most = f.func.IsReplaceAll || Whole(last) is not (>= 0 and < int.MaxValue and var times) ? int.MaxValue : (int)times;
                // (A dollar names a group, or is written twice for itself.)
                bool isPlain = !replacement.Contains('$');
                return Mapped(e, text, StringViewType.Default, node, (target, input) => new PatternReplaceStep(target, input, replaced, replacement, isPlain, most));
            }
            case ScalarExpr.Function { func.IsConcatString: true, args: { IsEmpty: false, Head: ScalarExpr.Literal separator, Tail: var items } } when TextOf(separator) is { } between:
                return Joined(e, [.. items.SelectMany((item, i) => i == 0 || between.Length == 0 ? (ScalarExpr[])[item] : [Text(between), item])], node);
            case ScalarExpr.Function { func.IsFormatString: true, args: { IsEmpty: false, Head: ScalarExpr.Literal { value: LiteralValue.String { Item: var format } }, Tail: var items } }:
            {
                // Nothing but places for the arguments: a brace that stands for itself is written twice.
                string[] pieces = format.Split("{}");
                if (pieces.Length != items.Length + 1 || pieces.Any(static p => p.AsSpan().ContainsAny('{', '}'))) return null;
                return Joined(e, [.. pieces.Zip([.. items, Text("")], static (p, item) => (ScalarExpr[])[Text(p), item]).SelectMany(static p => p).Where(static p => p is not ScalarExpr.Literal { value: LiteralValue.String { Item: "" } })], node);
            }
            case ScalarExpr.Binary { op.IsStringConcat: true } joined:
                return Joined(e, [joined.left, joined.right], node);
            case ScalarExpr.Function { func: ScalarFunction.Round { mode: var mode }, args: { IsEmpty: false, Head: var number, Tail: var places } } when TypeOf(e) is { } rounded && Places(places) is { } digits:
                return Rounded(e, number, digits, mode.IsHalfToEven ? MidpointRounding.ToEven : mode.IsToZero ? MidpointRounding.ToZero : MidpointRounding.AwayFromZero, rounded, node);
            // The logarithms to the bases 2 and 10 have functions of their own, exact where the general one is not (1000 to the base 10).
            case ScalarExpr.Function { func.IsLog: true, args: [var number, ScalarExpr.Literal { value: LiteralValue.Float64 { Item: (2 or 10) and var to } }] } when TypeOf(number) is DoubleType && TypeOf(e) is DoubleType:
                return Mapped(e, number, DoubleType.Default, node, (target, input) => new MathStep(target, input, DoubleType.Default, to == 2 ? MathFunction.Log2 : MathFunction.Log10));
            // A floating sort key as an integer in .NET's order (NaN first, -0.0 as 0.0).
            case ScalarExpr.Function { func.IsFloatOrderKey: true, args: [var number] } when TypeOf(number) is (FloatType or DoubleType) and var ordered && TypeOf(e) is Int64Type:
                return Mapped(e, number, Int64Type.Default, node, (target, input) => new FloatOrderKeyStep(target, input, ordered));
            case ScalarExpr.Function { func: var f, args: [var number] } when OfOne(f) is { } function && TypeOf(number) is (FloatType or DoubleType) and var floating && ValueTypes.Same(TypeOf(e) ?? NullType.Default, floating):
                return Mapped(e, number, floating, node, (target, input) => new MathStep(target, input, floating, function));
            case ScalarExpr.Function { func: var f, args: [var first, var second] } when OfTwo(f) is { } function && TypeOf(first) is (FloatType or DoubleType) and var floating
                && ValueTypes.Same(TypeOf(second) ?? NullType.Default, floating) && ValueTypes.Same(TypeOf(e) ?? NullType.Default, floating):
            {
                int x = Bind(first, node), y = Bind(second, node);
                if (x == None || y == None) return None;
                return Made(e, floating, [x, y], target => new MathStep2(target, x, y, floating, function));
            }
            case ScalarExpr.Binary { op.IsPower: true } power when TypeOf(power.left) is DoubleType && TypeOf(power.right) is DoubleType:
            {
                int x = Bind(power.left, node), y = Bind(power.right, node);
                if (x == None || y == None) return None;
                return Made(e, DoubleType.Default, [x, y], target => new MathStep2(target, x, y, DoubleType.Default, MathFunction2.Pow));
            }
            case ScalarExpr.Function { func: { IsBitLeftShift: true } or { IsBitRightShift: true }, args: [var bits, var count] } f when TypeOf(bits) is IntegerType moved && TypeOf(count) is Int32Type:
            {
                int x = Bind(bits, node), by = Bind(count, node);
                if (x == None || by == None) return None;
                return Made(e, moved, [x, by], target => new ShiftStep(target, x, by, StorageTypes.Of(moved), f.func.IsBitLeftShift));
            }
            case ScalarExpr.Function { func: { IsBitwiseCountOnes: true } or { IsBitwiseLeadingZeros: true } or { IsBitwiseTrailingZeros: true }, args: [var bits] } f when TypeOf(bits) is IntegerType of && TypeOf(e) is UInt32Type:
                return Mapped(e, bits, UInt32Type.Default, node, (target, input) => new BitCountStep(target, input, StorageTypes.Of(of),
                    f.func.IsBitwiseCountOnes ? BitCount.Ones : f.func.IsBitwiseLeadingZeros ? BitCount.LeadingZeros : BitCount.TrailingZeros));
            // The members of an enum: values that must be some of a list, and what stands for each of them.
            case ScalarExpr.Function { func: ScalarFunction.RequireListed { values: var listed, message: var message }, args: [var value, var guard] } when IsTrue(guard) && TypeOf(value) is IntegerType:
            {
                int values = Bind(value, node), test = Bind(ScalarExpr.NewInList(value, InListSource.NewLiterals(listed), false, false), node);
                if (values == None || test == None) return None;
                int target = Add(_registers[values].Type, e, _guard ?? Under(values));
                Steps.Add(new ListedStep(target, values, test, message, Active(node)));
                return target;
            }
            case ScalarExpr.Function { func: ScalarFunction.ReplaceStrict { oldValues: var old, newValues: var given }, args: { IsEmpty: false } args } f
                when TypeOf(args.Head) is { } from && Written(f.returnType) is { } to && LookupOf(old, from, given, to) is { } lookup:
            {
                // (Without a value for those not listed, one fails the query.)
                bool isStrict = args.Tail.IsEmpty;
                int values = Bind(args.Head, node), otherwise = isStrict ? None : Bind(args.Tail.Head, node);
                if (values == None || !isStrict && (otherwise == None || Common(TypeOf(otherwise), to) is null)) return None;
                IArrowType type = ValueTypes.IsBytes(to) ? StringViewType.Default : to;
                return isStrict
                    ? Failing(e, type, [values], true, true, 0, node, (target, active, shown) => new LookupStep(target, values, lookup, active!, shown))
                    : Made(e, type, [values, otherwise], target => new LookupOrStep(target, values, otherwise, lookup));
            }
            case ScalarExpr.Function { func: ScalarFunction.JsonRead { reading: var reading, path: var path }, args: [var text, var guard] } when IsTrue(guard) && IsText(text):
            {
                int input = Bind(text, node);
                IArrowType read = reading.IsLength ? Int64Type.Default : reading.IsExists ? BooleanType.Default : reading.IsNames ? s_texts : StringViewType.Default;
                return input == None ? None : Failing(e, read, [input], true, true, 0, node, (target, active, shown) => new JsonStep(target, input, JsonPath.Parse(path), reading, active!, shown));
            }
            case ScalarExpr.Function { func.IsJsonValid: true, args: [var text] } when IsText(text):
                return Mapped(e, text, BooleanType.Default, node, static (target, input) => new IsJsonStep(target, input));
            // Where a guard is not true there is null, and no failure.
            case ScalarExpr.Function { func: var f, args: [var value, var guard], returnType: var type } when (f.IsCheckedRescale || f.IsCheckedNarrow || f.IsCheckedCast || f.IsRequireListed || f.IsJsonRead) && !IsTrue(guard):
                return Guarded(guard, type, always => ScalarExpr.NewFunction(f, Microsoft.FSharp.Collections.ListModule.OfArray([value, always]), type));
            case ScalarExpr.Function { func: { IsRequirePresent: true } required, args: var given } when !IsTrue(given.Last()) && TypeOf(given.Head) is { } present:
                return Guarded(given.Last(), LogicalType.NewArrow(present), always => ScalarExpr.NewFunction(required, ListModule.OfArray([.. given.SkipLast(1), always]), LogicalType.NewArrow(present)));
            case ScalarExpr.Function { func: { IsVectorDistance: true } vectors, args: [var one, var other, var guard], returnType: var type } when !IsTrue(guard):
                return Guarded(guard, type, always => ScalarExpr.NewFunction(vectors, Microsoft.FSharp.Collections.ListModule.OfArray([one, other, always]), type));
            case ScalarExpr.Function { func: { IsSeriesCount: true } numbers, args: [var first, var stop, var step, var guard], returnType: var type } when !IsTrue(guard):
                return Guarded(guard, type, always => ScalarExpr.NewFunction(numbers, Microsoft.FSharp.Collections.ListModule.OfArray([first, stop, step, always]), type));
            case ScalarExpr.Function { func: { IsAssertCount: true } check, args: [var count, var value, var guard] } when !IsTrue(guard) && TypeOf(value) is { } held:
                return Guarded(guard, LogicalType.NewArrow(held), always => ScalarExpr.NewFunction(check, Microsoft.FSharp.Collections.ListModule.OfArray([count, value, always]), LogicalType.NewArrow(held)));
            default:
                return null;
        }

        // A string looked for in another, of the row or the same for every one.
        // (A group the pattern has not, or a text that is no pattern: not supported.)
        int? Matched(ScalarExpr text, string pattern, PatternUse use, IArrowType type, Func<TextPattern, int>? group = null)
        {
            if (!IsText(text) || PatternOf(pattern) is not { } read || (group?.Invoke(read) ?? 0) is not (>= 0 and var number) || number > read.Groups) return null;
            return Mapped(e, text, type, node, (target, input) => new PatternStep(target, input, read, use, number));
        }

        static TextPattern? PatternOf(string pattern)
        {
            try
            {
                return new(pattern, mayBacktrack: true);
            }
            catch (ArgumentException)
            {
                return null;
            }
        }

        int? Searched(ScalarExpr text, ScalarExpr search, TextSearch what, IArrowType type)
        {
            if (!IsText(text) || !IsText(search)) return null;
            int texts = Bind(text, node), wanted = Bind(search, node);
            return texts == None || wanted == None ? None : Made(e, type, [texts, wanted], target => new SearchStep(target, texts, wanted, what));
        }

        int ByRow(ScalarExpr[] operands, RowRewriteStep.Kernel kernel)
        {
            int[] inputs = [.. operands.Select(o => Bind(o, node))];
            return inputs.Contains(None) ? None : Made(e, StringViewType.Default, inputs, target => new RowRewriteStep(target, inputs, kernel));
        }

        ScalarExpr Wide(ScalarExpr number) => TypeOf(number) is Int64Type ? number : ScalarExpr.NewCast(number, LogicalTypes.Int64, false);

        // Whether a culture writes what a custom format asks for as the invariant one does. (A '%' is .NET's too, and strftime's here.)
        static bool IsInvariant(string format, string culture)
        {
            if (format.Contains('%')) return false;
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
            _ => null,
        };

        static MathFunction? OfOne(ScalarFunction f) => f switch
        {
            { IsFloor: true } => MathFunction.Floor,
            { IsCeil: true } => MathFunction.Ceiling,
            { IsTruncate: true } => MathFunction.Truncate,
            { IsSqrt: true } => MathFunction.Sqrt,
            { IsCbrt: true } => MathFunction.Cbrt,
            { IsExp: true } => MathFunction.Exp,
            { IsLog: true } => MathFunction.Log,
            { IsSin: true } => MathFunction.Sin,
            { IsCos: true } => MathFunction.Cos,
            { IsTan: true } => MathFunction.Tan,
            { IsAsin: true } => MathFunction.Asin,
            { IsAcos: true } => MathFunction.Acos,
            { IsAtan: true } => MathFunction.Atan,
            { IsSinh: true } => MathFunction.Sinh,
            { IsCosh: true } => MathFunction.Cosh,
            { IsTanh: true } => MathFunction.Tanh,
            _ => null,
        };

        static MathFunction2? OfTwo(ScalarFunction f) => f switch
        {
            { IsLog: true } => MathFunction2.Log,
            { IsPow: true } => MathFunction2.Pow,
            { IsAtan2: true } => MathFunction2.Atan2,
            _ => null,
        };

        // The dates of times: only those in seconds or milliseconds reach days that no date counts, which fail a strict cast on the rows of its branch and are null otherwise.
        int Dated(ScalarExpr time, TimestampType type, bool strict)
        {
            int times = Bind(time, node);
            if (times == None) return None;
            return Failing(e, Date32Type.Default, [times], strict, type.Unit is TimeUnit.Second or TimeUnit.Millisecond, 0, node, (target, active, shown) => new DateStep(target, times, type, active, shown));
        }

        static ScalarExpr Trimmed(ScalarExpr text) =>
            ScalarExpr.NewFunction(ScalarFunction.Strip, Microsoft.FSharp.Collections.ListModule.OfArray([text, ScalarExpr.NewLiteral(LiteralValue.NewNull(LogicalTypes.String))]), LogicalTypes.String);

        int Guarded(ScalarExpr guard, LogicalType type, Func<ScalarExpr, ScalarExpr> under)
        {
            ScalarExpr none = ScalarExpr.NewLiteral(LiteralValue.NewNull(type));
            return Bind(guard is ScalarExpr.Literal ? none : ScalarExpr.NewConditional(guard, under(ScalarExpr.NewLiteral(LiteralValue.NewBool(true))), none), node);
        }
    }

    /// <summary>Strings read as values of <paramref name="type"/>: one that is none fails the query on the rows of the branch being bound (<paramref name="strict"/>), or is null.</summary>
    private int Read(ScalarExpr e, ScalarExpr text, IArrowType type, bool strict, string node)
    {
        int input = Bind(text, node);
        if (input == None) return None;
        return Failing(e, type, [input], strict, true, OwnDigits(type), node, (target, active, shown) => new TextCastStep(target, input, type, active, shown));
    }

    /// <summary>Texts and integers as a table to look values up in; null for values of other types, or one its type does not hold. (A key the column's type does not hold is in no row.)</summary>
    private static Lookup? LookupOf(IEnumerable<LiteralValue> keys, IArrowType from, IEnumerable<LiteralValue> values, IArrowType to)
    {
        if (!IsLookedUp(from) || !IsLookedUp(to)) return null;
        (byte[]? Key, byte[]? Value)[] pairs = [.. keys.Zip(values, (key, value) => (Stored(key, from), Stored(value, to))).Where(static pair => pair.Item1 is not null)];
        return pairs.Any(static pair => pair.Value is null) ? null
            : new(StorageTypes.InBlocks(from), [.. pairs.Select(static pair => pair.Key!)], StorageTypes.InBlocks(to), [.. pairs.Select(static pair => pair.Value!)]);

        static bool IsLookedUp(IArrowType type) => type is IntegerType or StringType or StringViewType;
    }

    private static IArrowType UuidType => ((LogicalType.Arrow)LogicalTypes.Uuid).arrowType;

    /// <summary>Lists of strings.</summary>
    private static readonly ListType s_texts = new(new Apache.Arrow.Field("item", StringViewType.Default, true));

    /// <summary>Whether an expression over registers gives strings.</summary>
    private bool IsText(ScalarExpr text) => TypeOf(text) is StringType or StringViewType;

    /// <summary>Whether an expression over registers gives binaries, of any length each.</summary>
    private bool IsBinary(ScalarExpr bytes) => TypeOf(bytes) is BinaryType or BinaryViewType;

    /// <summary>How a function takes values of a type: strings and binaries as views.</summary>
    private static StorageType StorageOf(IArrowType type) => type is NullType ? StorageType.Null : ValueTypes.IsBytes(type) ? StorageType.Views : StorageTypes.Of(type);

    /// <summary>Whether a guard is the literal true: every row is taken.</summary>
    private static bool IsTrue(ScalarExpr guard) => guard is ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } };

    private static ScalarExpr Text(string value) => ScalarExpr.NewLiteral(LiteralValue.NewString(value));

    /// <summary>The text of a literal, empty for a null; null for one of another type.</summary>
    private static string? TextOf(ScalarExpr.Literal literal) => literal.value switch
    {
        LiteralValue.String s => s.Item,
        LiteralValue.Null => "",
        _ => null,
    };

    /// <summary>Strings one behind another; null where one of them is of another type.</summary>
    private int? Joined(ScalarExpr e, ScalarExpr[] pieces, string node)
    {
        if (!pieces.All(p => TypeOf(p) is StringType or StringViewType or NullType)) return null;
        // Literals that follow one another are one piece, and an empty one is none: fewer pieces to put behind each other for every row.
        List<ScalarExpr> joined = [];
        string known = "";
        foreach (ScalarExpr piece in pieces)
        {
            if (piece is ScalarExpr.Literal literal && TextOf(literal) is { } text)
            {
                known += text;
                continue;
            }
            if (known.Length > 0) joined.Add(Text(known));
            known = "";
            joined.Add(piece);
        }
        if (known.Length > 0 || joined.Count == 0) joined.Add(Text(known));
        int[] inputs = [.. joined.Select(p => Bind(p, node))];
        if (inputs.Contains(None)) return None;
        return Made(e, StringViewType.Default, inputs, target => new ConcatStep(target, inputs));
    }

    /// <summary>The places a number is rounded to: none said are 0; null where they are no literal, or below 0.</summary>
    private static long? Places(FSharpList<ScalarExpr> args) => args switch
    {
        [] => 0,
        [ScalarExpr.Literal digits] => Whole(digits) is >= 0 and var places ? places : null,
        _ => null,
    };

    private int? Rounded(ScalarExpr e, ScalarExpr number, long digits, MidpointRounding mode, IArrowType type, string node)
    {
        switch (type)
        {
            case IntegerType:
                return Bind(number, node);
            // As many places as .NET rounds to.
            case FloatType or DoubleType when digits <= (type is FloatType ? 6 : 15):
                return Mapped(e, number, type, node, (target, input) => new RoundStep(target, input, type, (int)digits, mode));
            case Decimal128Type { Scale: >= 0 } decimals when TypeOf(number) is Decimal128Type:
            {
                int input = Bind(number, node);
                if (input == None || digits >= decimals.Scale) return input;
                // Rounded up, 9.99 is 10.0.
                int most = _registers[input].Digits + (mode == MidpointRounding.ToZero ? 0 : 1);
                return Failing(e, type, [input], true, most > DecimalMath.MaxDigits, most, node,
                    (target, active, shown) => new DecimalRoundStep(target, new(input, decimals.Scale), decimals.Scale - (int)digits, mode, active!, shown));
            }
            default:
                return null;
        }
    }

    private int Mapped(ScalarExpr e, ScalarExpr operand, IArrowType type, string node, Func<int, int, Step> step)
    {
        int input = Bind(operand, node);
        if (input == None) return None;
        return Made(e, type, [input], target => step(target, input));
    }

    /// <summary>A new register of <paramref name="type"/> for <paramref name="e"/>, made of <paramref name="inputs"/> by the step that <paramref name="step"/> gives for it.</summary>
    private int Made(ScalarExpr e, IArrowType type, ReadOnlySpan<int> inputs, Func<int, Step> step, int digits = 0)
    {
        int target = Add(type, e, Under(inputs), digits);
        Steps.Add(step(target));
        return target;
    }

    private static long? Whole(ScalarExpr.Literal literal) => literal.value switch
    {
        LiteralValue.Int32 i => i.Item,
        LiteralValue.Int64 i => i.Item,
        LiteralValue.UInt32 i => i.Item,
        _ => null,
    };
}
