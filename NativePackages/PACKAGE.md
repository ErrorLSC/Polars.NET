# Polars.NET.Native

The native engine of [Polars.NET](https://www.nuget.org/packages/Polars.NET) and
[Polars.FSharp](https://www.nuget.org/packages/Polars.FSharp), one package per platform. It holds the library only:
install it beside `Polars.NET` or `Polars.FSharp`, in the same version.

| Platform | Package |
|---|---|
| Windows x64 | `Polars.NET.Native.win-x64` |
| Linux x64 (glibc 2.28 or later) | `Polars.NET.Native.linux-x64` |
| Linux arm64 (glibc 2.28 or later) | `Polars.NET.Native.linux-arm64` |
| Linux x64 (musl, e.g. Alpine) | `Polars.NET.Native.linux-musl-x64` |
| Linux arm64 (musl, e.g. Alpine) | `Polars.NET.Native.linux-musl-arm64` |
| macOS arm64 (Apple silicon) | `Polars.NET.Native.osx-arm64` |

```bash
dotnet add package Polars.NET
dotnet add package Polars.NET.Native.linux-x64
```

An application that runs on several platforms references several of these packages. The x64 builds need a processor
with AVX2 (x86-64-v3).

## Links

* Documentation: <https://errorlsc.github.io/Polars.NET>
* Source and issues: <https://github.com/ErrorLSC/Polars.NET>
