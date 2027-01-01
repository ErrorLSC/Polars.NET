using System.Globalization;
using System.Text;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Text;
using Microsoft.FSharp.Collections;
using PathPart = Kaminari.Sazanami.Text.PathPart;
using TextMeasure = Kaminari.Sazanami.Text.TextMeasure;

namespace Kaminari.Inazuma.Binding;

// Functions of strings.
internal sealed partial class ExpressionBinder
{
    /// <summary>The register of a function of strings and of bytes, but those that look for a pattern, and of conversions from and to them. Null for another expression.</summary>
    private int? OfText(ScalarExpr e, string node)
    {
        switch (e)
        {
            case ScalarExpr.Function { func.IsSlice: true, args: [var text, ScalarExpr.Literal start, ScalarExpr.Literal count] } // without a count (null) to the end
                when IsText(text) && Whole(start) is { } from and >= 0 && (count.value is LiteralValue.Null ? long.MaxValue : Whole(count)) is { } length and >= 0:
                return Mapped(e, text, TypeOf(text)!, node, (in block, scratch, memo) => TextBlocks.Substring(block, from, length, scratch, memo), asksEntries: false);
            // Values as text, and text as values: a text that is none fails a checked cast on the rows of its branch, and is null otherwise.
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: StringType or StringViewType } } c when TypeOf(c.expr) is { } shown && TextBlocks.Shows(shown):
                return Mapped(e, c.expr, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.Shown(block, shown, scratch, memo, wanted));
            // (A date or a time is read from text without the space around it, also where no pass made the cast a function.)
            case ScalarExpr.Cast { isStrict: false, targetType: LogicalType.Arrow { arrowType: var read } } c when IsText(c.expr) && TextBlocks.Reads(read):
                return Read(e, read is Date32Type or TimeType or TimestampType ? WithoutSpace(c.expr) : c.expr, read, strict: false, node);
            case ScalarExpr.Function { func.IsStrIsoTemporal: true, args: [var text], returnType: LogicalType.Arrow { arrowType: (Date32Type or TimeType or TimestampType) and var read } } when IsText(text) && TextBlocks.Reads(read):
                return Read(e, WithoutSpace(text), read, strict: false, node);
            case ScalarExpr.Function { func.IsCheckedCast: true, args: [var text, var guard], returnType: LogicalType.Arrow { arrowType: var read } } when IsTrue(guard) && IsText(text) && TextBlocks.Reads(read):
                return Read(e, text, read, strict: true, node);
            case ScalarExpr.Function { func.IsStrToInteger: true, args: [var text, ScalarExpr.Literal ten], returnType: LogicalType.Arrow { arrowType: IntegerType whole } } when IsText(text) && Whole(ten) is 10:
                return Mapped(e, text, whole, node, (target, input) => new DigitsStep(target, input, whole));
            // What .NET's own methods read of a text.
            case ScalarExpr.Function { func: ScalarFunction.ParsedText { reading: TextReading.Number { styles: var styles, culture: var culture } }, args: [var text], returnType: LogicalType.Arrow { arrowType: var number } } when IsText(text):
            {
                NumberFormatInfo symbols = CultureInfo.GetCultureInfo(culture).NumberFormat;
                return Mapped(e, text, number, node, (in block, scratch, memo, wanted) => TextBlocks.NumbersParsed(block, number, styles, symbols, scratch, memo, wanted), OwnDigits(number));
            }
            case ScalarExpr.Function { func: ScalarFunction.ParsedDecimal { styles: var styles, culture: var culture }, args: [var text, var guard], returnType: LogicalType.Arrow { arrowType: Decimal128Type parsed } } when IsText(text) && IsTrue(guard):
            {
                int texts = Bind(text, node);
                NumberFormatInfo symbols = CultureInfo.GetCultureInfo(culture).NumberFormat;
                return texts == None ? None : Failing(e, parsed, [texts], true, true, OwnDigits(parsed), node, (target, active, shown) => new ParsedDecimalStep(target, texts, parsed, styles, symbols, active!, shown));
            }
            case ScalarExpr.Function { func: ScalarFunction.ParsedText { reading: TextReading.Time { formats: var formats, styles: var styles, culture: var named } }, args: [var text], returnType: LogicalType.Arrow { arrowType: var time } } when IsText(text):
            {
                string[] exact = [.. formats];
                CultureInfo culture = CultureInfo.GetCultureInfo(named);
                return Mapped(e, text, time, node, (in block, scratch, memo, wanted) => TextBlocks.TimesParsed(block, time, exact, styles, culture, scratch, memo, wanted));
            }
            case ScalarExpr.Function { func: ScalarFunction.ParsedText { reading: TextReading.Span { formats: var formats, styles: var styles, culture: var named } }, args: [var text] } when IsText(text):
            {
                string[] exact = [.. formats];
                CultureInfo culture = CultureInfo.GetCultureInfo(named);
                return Mapped(e, text, DurationType.Microsecond, node, (in block, scratch, memo, wanted) => TextBlocks.SpansParsed(block, exact, styles, culture, scratch, memo, wanted));
            }
            case ScalarExpr.Function { func: ScalarFunction.ParsedText { reading: TextReading.Guid { format: var format } }, args: [var text] } when IsText(text):
                return Mapped(e, text, BinaryViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.GuidsParsed(block, format, scratch, memo, wanted));
            case ScalarExpr.Function { func: ScalarFunction.ParsedText { reading: TextReading.Member { members: var members, ignoreCase: var ignoreCase } }, args: [var text], returnType: LogicalType.Arrow { arrowType: IntegerType number } } when IsText(text):
            {
                (string, long)[] named = [.. members.Select(static m => m.ToValueTuple())];
                return Mapped(e, text, number, node, (in block, scratch, memo, wanted) => TextBlocks.MembersParsed(block, number, named, ignoreCase, scratch, memo, wanted));
            }
            case ScalarExpr.Function { func: ScalarFunction.ParsedText { reading.IsDigits: true }, args: [var text, var numberBase], returnType: LogicalType.Arrow { arrowType: IntegerType whole } } when IsText(text) && TypeOf(numberBase) is IntegerType:
            {
                int texts = Bind(text, node), bases = Bind(Wide(numberBase), node);
                return texts == None || bases == None ? None : Made(e, whole, [texts, bases], target => new OfBaseStep(target, texts, bases, whole));
            }
            case ScalarExpr.Function { func: { IsToUpper: true } or { IsToLower: true } } f when f.args is [var text] && IsText(text):
                return Mapped(e, text, TypeOf(text)!, node, (in block, scratch, memo, wanted) => TextBlocks.Cased(block, f.func.IsToLower ? TextCase.Lower : TextCase.Upper, scratch, memo, wanted));
            case ScalarExpr.Function { func: { IsStrip: true } or { IsStripStart: true } or { IsStripEnd: true }, args: [var text, ScalarExpr.Literal { value: (LiteralValue.String or LiteralValue.Null) and var set }] } f when IsText(text):
                return Mapped(e, text, TypeOf(text)!, node, (target, input) => new StripStep(target, input, (set as LiteralValue.String)?.Item, !f.func.IsStripEnd, !f.func.IsStripStart));
            case ScalarExpr.Function { func: { IsStrip: true } or { IsStripStart: true } or { IsStripEnd: true }, args: [var text, var set] } f when IsText(text) && IsText(set):
            {
                bool atStart = !f.func.IsStripEnd, atEnd = !f.func.IsStripStart;
                return ByRow([text, set], (inputs, scratch, _) => TextBlocks.StrippedByRow(inputs[0], inputs[1], atStart, atEnd, scratch));
            }
            case ScalarExpr.Function { func: { IsLenChars: true } or { IsLenBytes: true } } f when f.args is [var text] && (IsText(text) || f.func.IsLenBytes && IsBinary(text)) && TypeOf(e) is UInt32Type:
                return Mapped(e, text, UInt32Type.Default, node, (in block, scratch, memo) => TextBlocks.Lengths(block, f.func.IsLenBytes, scratch, memo), asksEntries: false);
            case ScalarExpr.Function { func.IsGraphemeCount: true, args: [var text] } when IsText(text):
                return Mapped(e, text, Int64Type.Default, node, TextBlocks.ElementCounts);
            case ScalarExpr.Function { func.IsReverse: true, args: [var text] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, TextBlocks.Reversed);
            // No pattern: the bytes searched for as they are.
            case ScalarExpr.Function { func.IsReplaceAll: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: { Length: > 0 } search } }, ScalarExpr.Literal { value: LiteralValue.String { Item: var replacement } }, ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } }] } when IsText(text):
            {
                byte[] old = Encoding.UTF8.GetBytes(search);
                byte[] put = Encoding.UTF8.GetBytes(replacement);
                return Mapped(e, text, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.Replaced(block, old, put, scratch, memo, wanted));
            }
            case ScalarExpr.Function { func: { IsPadStart: true } or { IsPadEnd: true }, args: [var text, ScalarExpr.Literal count, ScalarExpr.Literal { value: LiteralValue.String { Item: var pad } }] } f
                when IsText(text) && Whole(count) is >= 0 and <= int.MaxValue and var length && pad.EnumerateRunes().Count() == 1:
            {
                byte[] filled = Encoding.UTF8.GetBytes(pad);
                return Mapped(e, text, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.Filled(block, -1, (int)length, f.func.IsPadStart ? TextAlign.End : TextAlign.Start, filled, scratch, memo, wanted));
            }
            case ScalarExpr.Function { func: { IsPadStart: true } or { IsPadEnd: true }, args: [var text, var count, var pad] } f when IsText(text) && TypeOf(count) is IntegerType && IsText(pad):
            {
                TextAlign align = f.func.IsPadStart ? TextAlign.End : TextAlign.Start;
                return ByRow([text, Wide(count), pad], (inputs, scratch, room) => TextBlocks.Filled(inputs[0], inputs[1], inputs[2], align, scratch, room));
            }
            case ScalarExpr.Function { func.IsStrPosition: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var search } }] } when IsText(text) && TypeOf(e) is Int64Type:
            {
                byte[] sought = Encoding.UTF8.GetBytes(search);
                return Mapped(e, text, Int64Type.Default, node, (in block, scratch, memo) => TextBlocks.Positions(block, sought, scratch, memo), asksEntries: false);
            }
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
            case ScalarExpr.Function { func: { IsSlice: true } or { IsGraphemeSlice: true }, args: [var text, var start, var count] } f when IsText(text) && TypeOf(start) is IntegerType && TypeOf(count) is IntegerType or NullType:
            {
                // (Without a count to the end: a null written out is none, one of a row makes the row null.)
                bool toEnd = count is ScalarExpr.Literal { value: LiteralValue.Null };
                int texts = Bind(text, node), starts = Bind(Wide(start), node), counts = toEnd ? -1 : Bind(Wide(count), node);
                if (texts == None || starts == None || counts == None && !toEnd) return None;
                return Made(e, StringViewType.Default, toEnd ? [texts, starts] : [texts, starts, counts], target => new RangeStep(target, texts, starts, toEnd ? -1 : counts, f.func.IsGraphemeSlice));
            }
            // The first characters, and the last: those from a place on.
            case ScalarExpr.Function { func.IsHead: true, args: [var text, var count] } when IsText(text) && TypeOf(count) is IntegerType:
                return Bind(ScalarExpr.NewFunction(ScalarFunction.Slice, ListModule.OfArray([text, ScalarExpr.NewLiteral(LiteralValue.NewInt64(0)), count]), LogicalTypes.String), node);
            case ScalarExpr.Function { func.IsTail: true, args: [var text, var count] } when IsText(text) && TypeOf(count) is IntegerType:
            {
                int texts = Bind(text, node);
                if (texts == None) return None;
                ScalarExpr length = ScalarExpr.NewFunction(ScalarFunction.LenChars, ListModule.OfArray([Name(texts)]), LogicalTypes.UInt32);
                ScalarExpr before = ScalarExpr.NewBinary(BinaryOp.Subtract, Wide(length), Wide(count));
                ScalarExpr start = ScalarExpr.NewFunction(ScalarFunction.NewExtremum(true, ExtremumRule.DotNet), ListModule.OfArray([before, ScalarExpr.NewLiteral(LiteralValue.NewInt64(0))]), LogicalTypes.Int64);
                return Bind(ScalarExpr.NewFunction(ScalarFunction.Slice, ListModule.OfArray([Name(texts), start, ScalarExpr.NewLiteral(LiteralValue.NewNull(LogicalTypes.Int64))]), LogicalTypes.String), node);
            }
            case ScalarExpr.Function { func.IsReplaceAll: true, args: [var text, var search, var replacement, var plain] } when IsTrue(plain) && IsText(text) && IsText(search) && IsText(replacement):
                return ByRow([text, search, replacement], static (inputs, scratch, room) => TextBlocks.Replaced(inputs[0], inputs[1], inputs[2], scratch, room));
            case ScalarExpr.Function { func.IsOverlay: true, args: { Length: 3 or 4 } args } when IsText(args[0]) && IsText(args[1]) && args.Skip(2).All(n => TypeOf(n) is IntegerType):
                return ByRow([args[0], args[1], .. args.Skip(2).Select(Wide)], Overlaid);
            case ScalarExpr.Function { func.IsStrRepeat: true, args: [var text, var times] } when IsText(text) && TypeOf(times) is Int64Type:
                return ByRow([text, times], static (inputs, scratch, room) => TextBlocks.Repeated(inputs[0], inputs[1], scratch, room));
            case ScalarExpr.Function { func.IsStrTranslate: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var from } }, ScalarExpr.Literal { value: LiteralValue.String { Item: var to } }] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, (target, input) => new TranslateStep(target, input, from, to));
            case ScalarExpr.Function { func.IsStripAccents: true, args: [var text] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, TextBlocks.WithoutAccents);
            case ScalarExpr.Function { func.IsUrlEncode: true, args: [var text] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, TextBlocks.UrlEncoded);
            case ScalarExpr.Function { func.IsUrlDecode: true, args: [var text] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, TextBlocks.UrlDecoded);
            case ScalarExpr.Function { func.IsByteSizeText: true, args: [var count] } when TypeOf(count) is Int64Type:
                return Mapped(e, count, StringViewType.Default, node, TextBlocks.ByteSizesShown);
            case ScalarExpr.Function { func.IsParsedByteSize: true, args: [var text] } when IsText(text):
                return Mapped(e, text, UInt64Type.Default, node, TextBlocks.ByteSizesRead);
            // Paths, whose names one character or another separates.
            case ScalarExpr.Function { func: ScalarFunction.PathPart { part: var part, separators: [<= '\x7F' and var separator, .. { Length: <= 1 }] and [.., <= '\x7F' and var other] }, args: [var path] } when IsText(path):
            {
                PathPart wanted = part.IsTopDirectory ? PathPart.TopDirectory : part.IsDirectory ? PathPart.Directory : part.IsFileName ? PathPart.FileName : PathPart.FileStem;
                return Mapped(e, path, StringViewType.Default, node, (in block, scratch, memo) => TextBlocks.PathPartsOf(block, wanted, (byte)separator, (byte)other, scratch, memo), asksEntries: false);
            }
            case ScalarExpr.Function { func: ScalarFunction.PathNames { separators: [<= '\x7F' and var separator, .. { Length: <= 1 }] and [.., <= '\x7F' and var other] }, args: [var path] } when IsText(path):
                return Mapped(e, path, s_texts, node, (target, input) => new PathNamesStep(target, input, (byte)separator, (byte)other));
            case ScalarExpr.Function { func.IsPathJoin: true, args: { IsEmpty: false } paths } when paths.All(IsText):
                return ByRow([.. paths], TextBlocks.PathsJoined);
            // Bytes: a text's are its own in UTF-8, stored as they are; a binary is the text it is in UTF-8, or null.
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: BinaryType or BinaryViewType } } c when IsText(c.expr):
                return Mapped(e, c.expr, BinaryViewType.Default, node, static (target, input) => new SameStorageStep(target, input));
            case ScalarExpr.Cast { isStrict: false, targetType: LogicalType.Arrow { arrowType: StringType or StringViewType } } c when IsBinary(c.expr):
                return Mapped(e, c.expr, StringViewType.Default, node, TextBlocks.TextsOfBytes, asksEntries: false);
            case ScalarExpr.Function { func: ScalarFunction.Digest { algorithm: var algorithm }, args: [var bytes] } when IsBinary(bytes):
                return Mapped(e, bytes, BinaryViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.Digested(block, algorithm.IsMd5 ? DigestKind.Md5 : algorithm.IsSha1 ? DigestKind.Sha1 : DigestKind.Sha256, scratch, memo, wanted));
            case ScalarExpr.Function { func.IsToUpper: true, args: [ScalarExpr.Function { func.IsHexEncode: true, args: [var bytes] }] } when IsBinary(bytes):
                return Mapped(e, bytes, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.BytesShown(block, BytesText.HexUpper, scratch, memo, wanted));
            case ScalarExpr.Function { func: { IsHexEncode: true } or { IsBase64Encode: true }, args: [var bytes] } f when IsBinary(bytes):
                return Mapped(e, bytes, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.BytesShown(block, f.func.IsHexEncode ? BytesText.HexLower : BytesText.Base64, scratch, memo, wanted));
            case ScalarExpr.Function { func.IsBinaryEncode: true, args: [var bytes] } when IsBinary(bytes):
                return Mapped(e, bytes, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.BytesShown(block, BytesText.Binary, scratch, memo, wanted));
            case ScalarExpr.Function { func.IsBinaryEncode: true, args: [var number] } when TypeOf(number) is Int64Type or UInt64Type:
            {
                bool isSigned = TypeOf(number) is Int64Type;
                return Mapped(e, number, StringViewType.Default, node, (in block, scratch, memo, wanted) => isSigned ? TextBlocks.BinaryOf<long>(block, scratch, memo, wanted) : TextBlocks.BinaryOf<ulong>(block, scratch, memo, wanted));
            }
            case ScalarExpr.Function { func.IsNumberInBase: true, args: [var number, var radix, var length] } when TypeOf(number) is Int64Type && TypeOf(radix) is Int64Type && TypeOf(length) is Int64Type:
                return ByRow([number, radix, length], static (inputs, scratch, room) => TextBlocks.InBase(inputs[0], inputs[1], inputs[2], scratch, room));
            case ScalarExpr.Function { func.IsBarText: true, args: [var number, var least, var greatest, var width] } bar when bar.args.All(a => TypeOf(a) is DoubleType):
                return ByRow([number, least, greatest, width], static (inputs, scratch, room) => TextBlocks.Bars(inputs[0], inputs[1], inputs[2], inputs[3], scratch, room));
            case ScalarExpr.Function { func: { IsHexDecode: true } or { IsBase64Decode: true }, args: [var text] } f when IsText(text):
                return Mapped(e, text, BinaryViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.BytesRead(block, f.func.IsBase64Decode, scratch, memo, wanted));
            case ScalarExpr.Function { func.IsBinaryDecode: true, args: [var text] } when IsText(text):
                return Mapped(e, text, BinaryViewType.Default, node, TextBlocks.BitsRead);
            case ScalarExpr.Function { func: ScalarFunction.NumberOfBytes { from: var from }, args: [var bytes] } when IsBinary(bytes):
                return Mapped(e, bytes, UInt64Type.Default, node, (in block, scratch, memo, wanted) => TextBlocks.NumbersOfBytes(block, from, scratch, memo, wanted));
            case ScalarExpr.Function { func: ScalarFunction.IntegerHex { upper: var upper }, args: [var number] } when TypeOf(number) is IntegerType shownHex:
                return Mapped(e, number, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.HexOf(block, shownHex, upper, scratch, memo, wanted));
            case ScalarExpr.Function { func: ScalarFunction.FormattedText { format: var filled }, args: [var text] } when IsText(text):
            {
                TextAlign align = NumberFormats.AlignOf(filled);
                byte[] fill = Encoding.UTF8.GetBytes(filled.Fill);
                return Mapped(e, text, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.Filled(block, filled.Precision?.Value ?? -1, filled.Width, align, fill, scratch, memo, wanted));
            }
            case ScalarExpr.Function { func: ScalarFunction.FormattedText { format: var format }, args: [var number] } when TypeOf(number) is { } numbers && TextBlocks.Formats(numbers):
            {
                NumberFormat written = NumberFormats.Of(format);
                return Mapped(e, number, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.NumbersFormed(block, numbers, written, scratch, memo, wanted));
            }
            // .NET's formats F and N.
            case ScalarExpr.Function { func: ScalarFunction.FixedText @fixed, args: [var number] } when TypeOf(number) is (FloatType or DoubleType or Decimal128Type) and var numbers && TextBlocks.Formats(numbers) && @fixed.digits <= NumberFormat.MaxPrecision:
            {
                NumberFormat written = NumberFormats.Of(@fixed);
                return Mapped(e, number, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.NumbersFormed(block, numbers, written, scratch, memo, wanted));
            }
            case ScalarExpr.Function { func: ScalarFunction.PercentText percent, args: [var number] } when TypeOf(number) is Decimal128Type and var numbers && TextBlocks.Formats(numbers) && percent.digits <= NumberFormat.MaxPrecision:
            {
                NumberFormat written = NumberFormats.Of(percent);
                return Mapped(e, number, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.NumbersFormed(block, numbers, written, scratch, memo, wanted));
            }
            // .NET's other formats, by .NET.
            case ScalarExpr.Function { func: var shown, args: [var number] } when NumberFormats.DotNetOf(shown) is { } written && TypeOf(number) is { } numbers && TextBlocks.Formats(numbers):
                return Mapped(e, number, StringViewType.Default, node, (in block, scratch, memo, wanted) => TextBlocks.NumbersWritten(block, numbers, written, scratch, memo, wanted));
            case ScalarExpr.Function { func.IsRegexEscape: true, args: [var text] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, TextBlocks.Escaped);
            case ScalarExpr.Function { func.IsToTitlecase: true, args: [var text] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, TextBlocks.Titled);
            case ScalarExpr.Function { func: var f, args: [var first, var second] } when MeasureOf(f) is { } measure && IsText(first) && IsText(second):
                return Measured(measure, first, second, null);
            case ScalarExpr.Function { func: var f, args: [var first, var second, var least] } when MeasureOf(f) is { } measure && IsText(first) && IsText(second) && TypeOf(least) is DoubleType:
                return Measured(measure, first, second, least);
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
                return Mapped(e, text, Int32Type.Default, node, TextBlocks.CodePoints, asksEntries: false);
            case ScalarExpr.Function { func.IsTextOfCodePoint: true, args: [var code] } when TypeOf(code) is Int64Type:
                return Mapped(e, code, StringViewType.Default, node, TextBlocks.OfCodePoints, asksEntries: false);
            // A char of .NET and its number.
            case ScalarExpr.Function { func.IsCharCode: true, args: [var text] } when IsText(text):
                return Mapped(e, text, Int32Type.Default, node, TextBlocks.CodeUnits, asksEntries: false);
            case ScalarExpr.Function { func.IsCharOfCode: true, args: [var code] } when TypeOf(code) is UInt16Type:
                return Mapped(e, code, StringViewType.Default, node, TextBlocks.OfCodeUnits, asksEntries: false);
            case ScalarExpr.Function { func: ScalarFunction.Normalize or ScalarFunction.IsNormalized } unnormalized when !TextNormalizer.IsAvailable:
                // (Without ICU .NET gives every text back as it is, and says it is normalized: wrong rows without a word.)
                Note($"{node}: {ExactExpressions.Text(Shown(unnormalized))}: .NET cannot normalize text here, for it runs without ICU. Turn InvariantGlobalization off (in the project file, or DOTNET_SYSTEM_GLOBALIZATION_INVARIANT=0) and install ICU (libicu; icu-libs on Alpine)");
                return None;
            case ScalarExpr.Function { func: ScalarFunction.Normalize { form: var form }, args: [var text] } when IsText(text):
                return Mapped(e, text, StringViewType.Default, node, (target, input) => new NormalizeStep(target, input, form));
            case ScalarExpr.Function { func: ScalarFunction.IsNormalized { form: var form }, args: [var text] } when IsText(text):
                return Mapped(e, text, BooleanType.Default, node, (target, input) => new IsNormalizedStep(target, input, form));
            case ScalarExpr.Function { func.IsFoldOrdinal: true, args: [var text] } when IsText(text):
                return Mapped(e, text, TypeOf(text)!, node, (in block, scratch, memo, wanted) => TextBlocks.Cased(block, TextCase.Folded, scratch, memo, wanted));
            case ScalarExpr.Function { func: { IsCompareOrdinal: true } or { IsCompareOrdinalIgnoreCase: true }, args: [var first, var second] } f when IsText(first) && IsText(second):
            {
                int x = Bind(first, node), y = Bind(second, node);
                if (x == None || y == None) return None;
                // (Of a null it is a number too.)
                int target = Add(Int32Type.Default, e, Under([x, y]));
                Steps.Add(new CompareTextStep(target, x, y, f.func.IsCompareOrdinalIgnoreCase));
                return target;
            }
            case ScalarExpr.Function { func.IsSplitPart: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: { Length: > 0 } separator } }, ScalarExpr.Literal number] } when IsText(text) && Whole(number) is >= 1 and var part:
            {
                byte[] between = Encoding.UTF8.GetBytes(separator);
                return Mapped(e, text, TypeOf(text)!, node, (in block, scratch, memo) => TextBlocks.SplitParts(block, between, part, scratch, memo));
            }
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
            case ScalarExpr.Function { func.IsStrSplitN: true, args: [var text, var separator, ScalarExpr.Literal count] } when IsText(text) && IsText(separator) && Whole(count) is >= 1 and <= int.MaxValue and var most:
            {
                int texts = Bind(text, node), separators = Bind(separator, node);
                return texts == None || separators == None ? None : Made(e, s_texts, [texts, separators], target => new SplitStep(target, texts, separators, (int)most));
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
            default:
                return null;
        }

        int Measured(TextMeasure measure, ScalarExpr first, ScalarExpr second, ScalarExpr? least)
        {
            bool isCount = measure <= TextMeasure.Mismatches;
            IArrowType type = isCount ? Int64Type.Default : DoubleType.Default;
            bool isFirst = first is ScalarExpr.Literal;
            if (least is null && (isFirst ? first : second) is ScalarExpr.Literal { value: LiteralValue.String { Item: var text } })
            {
                byte[] other = Encoding.UTF8.GetBytes(text);
                return Mapped(e, isFirst ? second : first, type, node, (in block, scratch, memo, wanted) =>
                    isCount ? TextBlocks.Measured<long>(block, other, isFirst, measure, scratch, memo, wanted) : TextBlocks.Measured<double>(block, other, isFirst, measure, scratch, memo, wanted));
            }
            int x = Bind(first, node), y = Bind(second, node), floor = least is null ? -1 : Bind(least, node);
            return x == None || y == None || least is not null && floor == None ? None
                : Made(e, type, least is null ? [x, y] : [x, y, floor], target => new MeasureStep(target, x, y, least is null ? -1 : floor, measure, isCount));
        }

        static TextMeasure? MeasureOf(ScalarFunction f) => f switch
        {
            { IsEditDistance: true } => TextMeasure.EditDistance,
            ScalarFunction.TextSimilarity { measure: var measure } =>
                measure.IsDamerauLevenshtein ? TextMeasure.Damerau : measure.IsMismatches ? TextMeasure.Mismatches : measure.IsJaccard ? TextMeasure.Jaccard : measure.IsJaro ? TextMeasure.Jaro : TextMeasure.JaroWinkler,
            _ => null,
        };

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

        static unsafe ColumnBlock Overlaid(ReadOnlySpan<ColumnBlock> inputs, BlockScratch scratch, TextRoom room)
        {
            ColumnBlock counts = inputs.Length == 4 ? inputs[3] : default;
            return TextBlocks.Overlaid(inputs[0], inputs[1], inputs[2], inputs.Length == 4 ? &counts : null, scratch, room);
        }

        ScalarExpr Wide(ScalarExpr number) => TypeOf(number) is Int64Type ? number : ScalarExpr.NewCast(number, LogicalTypes.Int64, false);
    }

    /// <summary>The register of a function that looks for a pattern in strings, .NET's or LIKE's. Null for another expression.</summary>
    private int? OfPattern(ScalarExpr e, string node)
    {
        switch (e)
        {
            // LIKE with any one character somewhere; without one it is a test of its pieces (FilterLowering).
            case ScalarExpr.Binary { op.IsRegexMatch: true, right: ScalarExpr.Literal { value: LiteralValue.String { Item: var shape } } } like when IsText(like.left) && FilterLowering.likeRuns(shape)?.Value is { } runs:
            {
                LikePattern whole = new(runs.Select(static run => run.Select(static piece => piece?.Value)));
                return Mapped(e, like.left, BooleanType.Default, node, (target, input) => new LikeStep(target, input, whole));
            }
            // Patterns, those of .NET.
            case ScalarExpr.Function { func.IsStrContains: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var pattern } }, ScalarExpr.Literal { value: LiteralValue.Bool { Item: false } }] }:
                return Matched(text, pattern, PatternUse.Test, BooleanType.Default);
            case ScalarExpr.Function { func.IsStrFind: true, args: [var text, ScalarExpr.Literal { value: LiteralValue.String { Item: var pattern } }, ScalarExpr.Literal { value: LiteralValue.Bool { Item: false } }] } when TypeOf(e) is Int64Type:
                return Matched(text, pattern, PatternUse.Place, Int64Type.Default);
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
    }
}
