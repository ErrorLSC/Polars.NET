// Every native buffer the tests make must be released: checked once all tests ran (see LeakCheckFramework).
[assembly: TestFramework("Polars.TestSupport.LeakCheckFramework", "Polars.TestSupport")]
