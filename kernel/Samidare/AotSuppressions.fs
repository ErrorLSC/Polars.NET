/// The query compiler reads expression trees by reflection, and makes types and calls of such trees: what the trimming and Native AOT analyzers warn of is what it is for. That it works
/// there is told by tests (tests/Kaminari.Aot.Tests compares every LINQ shape with the JIT's rows), so a user's `dotnet publish` is not told of it.
module internal Kaminari.Samidare.AotSuppressions

open System.Diagnostics.CodeAnalysis

[<Literal>]
let private Tested = "The compiler's reflection over expression trees; tests/Kaminari.Aot.Tests runs every LINQ shape under Native AOT."

[<assembly: UnconditionalSuppressMessage("Trimming", "IL2026", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("Trimming", "IL2055", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("Trimming", "IL2057", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("Trimming", "IL2060", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("Trimming", "IL2062", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("Trimming", "IL2065", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("Trimming", "IL2067", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("Trimming", "IL2070", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("Trimming", "IL2072", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("Trimming", "IL2075", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("Trimming", "IL2077", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("Trimming", "IL2080", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("Trimming", "IL2087", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("Trimming", "IL2090", Scope = "module", Justification = Tested)>]
[<assembly: UnconditionalSuppressMessage("AOT", "IL3050", Scope = "module", Justification = Tested)>]
do ()
