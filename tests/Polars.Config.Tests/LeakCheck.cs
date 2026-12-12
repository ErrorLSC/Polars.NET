// Every native buffer the tests make must be released: checked once all tests ran (see LeakCheckFramework).
[assembly: Xunit.TestFramework("Polars.TestSupport.LeakCheckFramework", "Polars.TestSupport")]
