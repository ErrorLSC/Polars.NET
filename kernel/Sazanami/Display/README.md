# Kaminari.Sazanami.Display

Helpers the C# and F# APIs use to show engine output: values as text, tables for a terminal, text made safe for one, and
HTML for LINQPad. Look here before writing a value formatter, a control-character filter or a LINQPad hook of your own.

## Which one to use

| You need | Use |
|---|---|
| A value of an Arrow array as text, of any type, nested ones too | `ValueText.Of` (`ArrowExtensions.FormatValue` in messages) |
| Columns of text as a table that fits a terminal | `TextTable.Format` |
| How many cells of a terminal a text takes, or its beginning that fits into some | `CellText.Width` / `CellText.Cut` |
| Text on one line that no terminal acts on | `CellText.OneLine` |
| Text that cannot break a terminal (no stray control characters or escape sequences) | `TerminalDisplayHelpers.SanitizeForDisplay` |
| HTML that LINQPad's `Dump()` renders as HTML (the `ToDump()` hooks) | `LinqPadInterop.TryWrapRawHtml` |

## Tables

* **`ValueText`** reads no more of a long value than asked for, and writes the same in every culture. Marks of the column
  (variants, geometries, unsigned 128-bit numbers) and the layout of a .NET type (a `Guid`'s byte order) are taken into account
  where they are given.
* **`CellText`** goes by what one reads as a character: a letter with its accents or an emoji of several code points is
  measured and cut as one. Chinese, Japanese, Korean and most emoji are two cells wide.
* **`TextTable`** cuts long texts first, down to 36 cells (a UUID), then leaves out columns in the middle. It asks only for the
  columns that may be shown.

## TerminalDisplayHelpers

* **`SanitizeForDisplay(text)`** replaces control characters (NUL, a lone CR, backspace, bell, ESC, …) with their
  Unicode Control Pictures (U+2400 + the code; DEL as U+2421).
* It keeps `\n`, `\r\n`, `\t` and spaces, so lines and indentation survive.
* Text with nothing to replace is returned as it is, without a copy; null gives an empty string.

## LinqPadInterop

* **`TryWrapRawHtml(html)`** wraps the HTML in LINQPad's `Util.RawHtml`, found at run time: there is no compile-time
  dependency on LINQPad.
* It returns null when LINQPad is not loaded or the call fails; the caller then falls back to its plain rendering.
* The lookup uses reflection, for LINQPad only: a trimmed or Native AOT app has no LINQPad, and the lookup returns
  null.
