# Kaminari.Sazanami.Display

Helpers the C# and F# APIs use to show engine output: text made safe for a terminal, and HTML for LINQPad. Look here
before writing a control-character filter or a LINQPad hook of your own.

## Which one to use

| You need | Use |
|---|---|
| Text that cannot break a terminal (no stray control characters or escape sequences) | `TerminalDisplayHelpers.SanitizeForDisplay` |
| HTML that LINQPad's `Dump()` renders as HTML (the `ToDump()` hooks) | `LinqPadInterop.TryWrapRawHtml` |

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
