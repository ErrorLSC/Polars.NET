using Pl = Polars.CSharp.Polars;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;

namespace Polars.Config.Tests;

public class ConfigTests
{
    [Fact]
    [Trait("Config", "ThreadPoolSize")]
    public void Test_Config_ThreadPoolSize()
    {
        Pl.Config.RestoreDefaults();
        ulong threads = Pl.ThreadPoolSize();
        Assert.True(threads > 0);
        Pl.Config["POLARS_MAX_THREADS"] = "8";
        Assert.Equal(8UL, Pl.ThreadPoolSize());
        Pl.Config.RestoreDefaults();
    }
    [Fact]
    [Trait("Config", "UsingBlock")]
    public void Test_Config_TableFormat()
    {
        Pl.Config.RestoreDefaults();
        using var df = Pl.CreateSeries("nihao", ["123", "321"]).ToFrame();
        Pl.Config.SetTableFormatting(TableFormatting.Nothing);
        string dfS1 = df.ToString();
        using (Pl.Config.SetTableHideDataFrameShape(true).BeginScope())
        {
            Assert.Equal("1", Pl.Config["POLARS_FMT_TABLE_HIDE_DATAFRAME_SHAPE_INFORMATION"]);
            using var s = Pl.CreateSeries("byebye", [114514, 1919810]);
            Pl.Config.SetTableFormatting(TableFormatting.AsciiFull);
            string dfString = s.ToFrame().ToString();
            Assert.DoesNotContain("shape", dfString);
            Assert.Contains("+", dfString);
        }

        Assert.Equal(dfS1, df.ToString());
        Pl.Config.RestoreDefaults();
        Assert.Contains("┘", df.ToString());
    }
    [Fact]
    [Trait("Config", "EngineAffinity")]
    public void Test_Config_EngineAffinity_RoundTrip()
    {
        Pl.Config.RestoreDefaults();
        try
        {
            (Engine Public, PlEngine Native)[] cases = [
                (Engine.Auto, PlEngine.Auto),
                (Engine.InMemory, PlEngine.InMemory),
                (Engine.Streaming, PlEngine.Streaming),
            ];
            foreach (var (pub, native) in cases)
            {
                Pl.Config.SetEngineAffinity(pub);
                Assert.Equal(native, NET.Core.Config.CoreConfig.EngineAffinity);
            }
        }
        finally
        {
            Pl.Config.RestoreDefaults();
        }
    }
    [Fact]
    [Trait("Config", "EngineAffinity")]
    public void Test_Config_EngineAffinity_Gpu_NotSupported()
    {
        Pl.Config.RestoreDefaults();
        try
        {
            Assert.Throws<NotSupportedException>(() => Pl.Config.SetEngineAffinity(Engine.Gpu));
        }
        finally
        {
            Pl.Config.RestoreDefaults();
        }
    }
    [Fact]
    [Trait("Config", "ResolveMetadataLevel")]
    public void Test_Config_ResolveMetadataLevel_RoundTrip()
    {
        Pl.Config.RestoreDefaults();
        try
        {
            PlResolveMode[] modes = [PlResolveMode.None, PlResolveMode.RowCounts, PlResolveMode.Full, PlResolveMode.Sampled];
            foreach (var mode in modes)
            {
                NET.Core.Config.CoreConfig.ResolveMetadataLevel = mode;
                NET.Core.Wrappers.PolarsWrapper.ReloadEnvVar("POLARS_RESOLVE_METADATA_LEVEL");
                Assert.Equal(mode, NET.Core.Config.CoreConfig.ResolveMetadataLevel);
            }
        }
        finally
        {
            Pl.Config.RestoreDefaults();
        }
    }
    [Theory]
    [Trait("Config", "SaveLoad")]
    [InlineData("not json")]
    [InlineData("""{"direct":{"float_precision":"5"}} x""")]       // text after the document
    [InlineData("""{"direct":{"float_precision":5}}""")]           // a setting that is neither a string nor null
    [InlineData("""{"environment":{"POLARS_VERBOSE":true}}""")]
    [InlineData("""[{"direct":{}}]""")]                            // not an object
    public void Load_refuses_text_that_is_not_a_saved_config_and_changes_nothing(string payload)
    {
        Pl.Config.RestoreDefaults();
        try
        {
            Assert.Throws<ArgumentException>(() => Pl.Config.Load(payload));
            Assert.DoesNotContain("float_precision", Pl.Config.Status(ifSet: true).Keys); // nothing applied before the refusal
            Assert.Null(Pl.Config["POLARS_VERBOSE"]);
        }
        finally
        {
            Pl.Config.RestoreDefaults();
        }
    }

    [Fact]
    [Trait("Config", "SaveLoad")]
    public void Load_takes_the_last_of_a_setting_given_twice_and_null_unsets()
    {
        Pl.Config.RestoreDefaults();
        try
        {
            Pl.Config.Load("""{"environment":{"POLARS_VERBOSE":"1"},"direct":{"float_precision":"3","FLOAT_PRECISION":"4","thousands_separator":null}}""");
            Assert.Equal("4", Pl.Config.Status(ifSet: true)["float_precision"]);
            Assert.Equal("1", Pl.Config["POLARS_VERBOSE"]);
            Pl.Config.Load("""{"environment":{"POLARS_VERBOSE":null}}""");
            Assert.Null(Pl.Config["POLARS_VERBOSE"]);
        }
        finally
        {
            Pl.Config.RestoreDefaults();
        }
    }

    [Fact]
    [Trait("Config", "SaveLoad")]
    public void Test_Config_SaveLoad()
    {
        Pl.Config.RestoreDefaults();

        try
        {
            Pl.Config
                .SetThousandsSeparator(true)
                .SetFloatPrecision(5)
                .SetVerbose(true)
                .SetStreamingChunkSize(65536)
                .SetEngineAffinity(Engine.Streaming);

            var dirtyStatus = Pl.Config.Status(ifSet: true);
            Assert.Contains("float_precision", dirtyStatus.Keys);
            Assert.Equal("5", dirtyStatus["float_precision"]);
            Assert.Equal("1", Pl.Config["POLARS_VERBOSE"]);

            string savedConfigPayload = Pl.Config.Save(ifSet: true);

            Assert.Contains("float_precision", savedConfigPayload);
            Assert.Contains("POLARS_VERBOSE", savedConfigPayload);

            Pl.Config.RestoreDefaults();

            var resetStatus = Pl.Config.Status(ifSet: true);
            Assert.DoesNotContain("float_precision", resetStatus.Keys);
            Assert.Null(Pl.Config["POLARS_VERBOSE"]);
            Assert.Null(Pl.Config["POLARS_IDEAL_MORSEL_SIZE"]);
            Assert.Null(Pl.Config["POLARS_ENGINE_AFFINITY"]);
            Assert.Null(Pl.Config["POLARS_VERBOSE"]);
            Assert.Null(Pl.Config["float_precision"]);

            Pl.Config.Load(savedConfigPayload);

            var restoredStatus = Pl.Config.Status(ifSet: true);
            Assert.Equal(".", restoredStatus["decimal_separator"]);
            Assert.Equal(",", restoredStatus["thousands_separator"]);
            Assert.Equal("5", restoredStatus["float_precision"]);

            Assert.Equal("1", Pl.Config["POLARS_VERBOSE"]);
            Assert.Equal("65536", Pl.Config["POLARS_IDEAL_MORSEL_SIZE"]);
            Assert.Equal("streaming", Pl.Config["POLARS_ENGINE_AFFINITY"]);
        }
        finally
        {
            Pl.Config.RestoreDefaults();
        }
    }
    [Fact]
    [Trait("Config", "SaveLoadFile")]
    public void Test_Config_SaveLoadFile()
    {
        Pl.Config.RestoreDefaults();

        string tempFilePath = Path.Combine(Path.GetTempPath(), $"polars_config_{Guid.NewGuid():N}.json");

        try
        {
            Pl.Config
                .SetThousandsSeparator(true)
                .SetFloatPrecision(7)
                .SetVerbose(true)
                .SetStreamingChunkSize(102400);

            Pl.Config.SaveToFile(tempFilePath, ifSet: true);

            Assert.True(File.Exists(tempFilePath));
            string fileContent = File.ReadAllText(tempFilePath);
            Assert.Contains("float_precision", fileContent);
            Assert.Contains("POLARS_VERBOSE", fileContent);

            Pl.Config.RestoreDefaults();

            var resetStatus = Pl.Config.Status(ifSet: true);
            Assert.DoesNotContain("float_precision", resetStatus.Keys);
            Assert.Null(Pl.Config["POLARS_VERBOSE"]);

            Pl.Config.LoadFromFile(tempFilePath);

            var restoredStatus = Pl.Config.Status(ifSet: true);
            Assert.Equal(".", restoredStatus["decimal_separator"]);
            Assert.Equal(",", restoredStatus["thousands_separator"]);
            Assert.Equal("7", restoredStatus["float_precision"]);
            Assert.Equal("1", Pl.Config["POLARS_VERBOSE"]);
            Assert.Equal("102400", Pl.Config["POLARS_IDEAL_MORSEL_SIZE"]);
        }
        finally
        {
            var configDf = DataFrame.ReadJson(tempFilePath);

            Assert.Contains("environment", configDf.Columns);
            Assert.Contains("direct", configDf.Columns);

            var precision = configDf
                .Select(Pl.Col("direct").Struct.Field("float_precision"));
            Assert.Equal("7", precision[0][0]);

            Pl.Config.RestoreDefaults();

            if (File.Exists(tempFilePath))
            {
                File.Delete(tempFilePath);
            }
        }
    }
    [Fact]
    [Trait("Config", "Format")]
    public void Test_Config_FormatSeparators_Coverage()
    {
        Pl.Config.RestoreDefaults();

        var df = DataFrame.FromColumns(new
        {
            FloatVal = new[] { 114514.1919810 },
            IntVal = new[] { 123456789 }
        });
        df.Show();
        using (Pl.Config.SetAsciiTables(true).BeginScope())
        {
            Assert.Equal("ASCII_FULL_CONDENSED", Pl.Config["POLARS_FMT_TABLE_FORMATTING"]);

            string asciiString = df.ToString();

            Assert.Contains("+", asciiString);
            Assert.DoesNotContain("┌", asciiString);
        }

        using (Pl.Config.SetDecimalSeparator(',').SetThousandsSeparator('.').BeginScope())
        {
            var deStatus = Pl.Config.Status(ifSet: true);
            Assert.Equal(",", deStatus["decimal_separator"]);
            Assert.Equal(".", deStatus["thousands_separator"]);

            string deString = df.ToString();

            Assert.Contains("114.514,", deString);
            Assert.Contains("123.456.789", deString);
        }

        using (Pl.Config.SetThousandsSeparator(true).BeginScope())
        {
            var enStatus = Pl.Config.Status(ifSet: true);
            Assert.Equal(".", enStatus["decimal_separator"]);
            Assert.Equal(",", enStatus["thousands_separator"]);

            string enString = df.ToString();
            Assert.Contains("114,514.", enString);
            Assert.Contains("123,456,789", enString);
        }

        Pl.Config.SetDecimalSeparator('$');

        Assert.Equal("$", Pl.Config["decimal_separator"]);
        string weirdString = df.ToString();
        df.Show();
        Assert.Contains("114514$19", weirdString);

        Pl.Config.RestoreDefaults();
    }
    [Fact]
    [Trait("Config", "DecimalAndFloatFormatting")]
    public void Test_Config_DecimalAndFloatFormatting()
    {
        Pl.Config.RestoreDefaults();

        var s = Pl.CreateSeries("DecimalVal", [12.3400m]);
        var df = s.ToFrame();

        using (Pl.Config.SetTrimDecimalZeros(true).BeginScope())
        {
            Assert.Equal("1", Pl.Config["trim_decimal_zeros"]);

            string trimmedString = df.ToString();

            Assert.Contains("12.34", trimmedString);
            Assert.DoesNotContain("12.3400", trimmedString);
        }

        using (Pl.Config.SetTrimDecimalZeros(false).BeginScope())
        {
            Assert.Equal("0", Pl.Config["trim_decimal_zeros"]);

            string untrimmedString = df.ToString();

            Assert.Contains("12.3400", untrimmedString);
        }

        var dfFloat = DataFrame.FromColumns(new { BigFloat = new[] { 123456789.123 } });

        using (Pl.Config.SetFormatFloat(FloatFormat.Mixed).BeginScope())
        {
            var status = Pl.Config.Status(ifSet: true);
            Assert.Equal("Mixed", status["float_format"]);

            string mixedString = dfFloat.ToString();
            Assert.Contains("e8", mixedString);
        }

        using (Pl.Config.SetFormatFloat(FloatFormat.Full).BeginScope())
        {
            var status = Pl.Config.Status(ifSet: true);
            Assert.Equal("Full", status["float_format"]);

            string fullString = dfFloat.ToString();
            Assert.DoesNotContain("e+", fullString);
            Assert.Contains("123456789.", fullString);
        }

        Pl.Config.SetFormatFloat(FloatFormat.Full);
        Assert.Equal("Full", Pl.Config["float_format"]);

        Pl.Config.RestoreDefaults();
    }
    [Fact]
    [Trait("Config", "LengthFormatting")]
    public void Test_Config_LengthFormatting_Coverage()
    {
        Pl.Config.RestoreDefaults();

        string longStr = "原神启动";
        var dfStr = DataFrame.FromColumns(new { Text = new[] { longStr } });

        using (Pl.Config.SetFormatStringLength(2).BeginScope())
        {
            Assert.Equal("2", Pl.Config["POLARS_FMT_STR_LEN"]);

            string strOutput = dfStr.ToString();
            Assert.DoesNotContain(longStr, strOutput);
            Assert.Contains("…", strOutput);
        }

        using (Pl.Config.SetFormatStringLength(999).BeginScope())
        {
            Assert.Equal("999", Pl.Config["POLARS_FMT_STR_LEN"]);
            string strOutput = dfStr.ToString();
            Assert.Contains(longStr, strOutput);
        }

        using var listSeries = Pl.IntRangesAsSeries(start: 0, end: 20, name: "MyList");
        var dfList = listSeries.ToFrame();

        using (Pl.Config.SetFormatTableCellListLength(0).BeginScope())
        {
            Assert.Equal("0", Pl.Config["POLARS_FMT_TABLE_CELL_LIST_LEN"]);

            string listOutput0 = dfList.ToString();
            Assert.Contains("[…]", listOutput0);
            Assert.DoesNotContain("0", listOutput0);
        }

        using (Pl.Config
            .SetFormatTableCellListLength(-1)
            .SetTableWidthChars(-1)
            .BeginScope())
        {
            Assert.Equal("-1", Pl.Config["POLARS_FMT_TABLE_CELL_LIST_LEN"]);
            Assert.Equal("-1", Pl.Config["POLARS_TABLE_WIDTH"]);

            string listOutputAll = dfList.ToString();
            Assert.Contains("0, 1, 2, 3, 4", listOutputAll);
        }

        Pl.Config.SetTableWidthChars(120);
        Assert.Equal("120", Pl.Config["POLARS_TABLE_WIDTH"]);

        Pl.Config.RestoreDefaults();
    }
    [Fact]
    [Trait("Config", "AlignmentFormatting")]
    public void Test_Config_AlignmentFormatting_Coverage()
    {
        Pl.Config.RestoreDefaults();

        var df = DataFrame.FromColumns(new
        {
            TextCol = new[] { "abc" },
            NumCol = new[] { 123 }
        });

        using (Pl.Config.SetTableWidthChars(-1).BeginScope())
        {
            using (Pl.Config.SetTableCellAlignment(Alignment.Right).BeginScope())
            {
                Assert.Equal("RIGHT", Pl.Config["POLARS_FMT_TABLE_CELL_ALIGNMENT"]);

                string rightOutput = df.ToString();
            }

            using (Pl.Config.SetTableCellNumericAlignment(Alignment.Left).BeginScope())
            {
                Assert.Equal("LEFT", Pl.Config["POLARS_FMT_TABLE_CELL_NUMERIC_ALIGNMENT"]);
            }
        }

        Pl.Config.SetTableCellAlignment(Alignment.Center);
        Assert.Equal("CENTER", Pl.Config["POLARS_FMT_TABLE_CELL_ALIGNMENT"]);

        Pl.Config.RestoreDefaults();
    }
    [Fact]
    [Trait("Config", "DimensionsFormatting")]
    public void Test_Config_DimensionsFormatting_Coverage()
    {
        Pl.Config.RestoreDefaults();

        var df = DataFrame.FromColumns(new
        {
            ColA = new[] { 1, 2, 3 },
            ColB = new[] { 4, 5, 6 },
            ColC = new[] { 7, 8, 9 }
        });

        using (Pl.Config.SetTableWidthChars(-1).BeginScope())
        {

            using (Pl.Config.SetTableRows(1).BeginScope())
            {
                Assert.Equal("1", Pl.Config["POLARS_FMT_MAX_ROWS"]);

                string rowFoldOutput = df.ToString();

                Assert.DoesNotContain("3 │ 6 │ 9", rowFoldOutput);

                Assert.Contains("…", rowFoldOutput);
            }

            using (Pl.Config.SetTableRows(-1).BeginScope())
            {
                Assert.Equal("-1", Pl.Config["POLARS_FMT_MAX_ROWS"]);

                string rowFullOutput = df.ToString();

                Assert.DoesNotContain("…", rowFullOutput);
            }

            using (Pl.Config.SetTableCols(1).BeginScope())
            {
                Assert.Equal("1", Pl.Config["POLARS_FMT_MAX_COLS"]);

                string colFoldOutput = df.ToString();

                Assert.DoesNotContain("ColC", colFoldOutput);
                Assert.Contains("…", colFoldOutput);
            }

            using (Pl.Config.SetTableCols(-1).BeginScope())
            {
                Assert.Equal("-1", Pl.Config["POLARS_FMT_MAX_COLS"]);

                string colFullOutput = df.ToString();
                Assert.Contains("ColC", colFullOutput);
            }

            using (Pl.Config.SetTableColumnDataTypeInline(true).BeginScope())
            {
                Assert.Equal("1", Pl.Config["POLARS_FMT_TABLE_INLINE_COLUMN_DATA_TYPE"]);

                string inlineOutput = df.ToString();

                Assert.Contains("ColA (i32)", inlineOutput);
            }

            using (Pl.Config.SetTableColumnDataTypeInline(false).BeginScope())
            {
                Assert.Equal("0", Pl.Config["POLARS_FMT_TABLE_INLINE_COLUMN_DATA_TYPE"]);

                string noInlineOutput = df.ToString();

                Assert.Contains("---", noInlineOutput);
                Assert.DoesNotContain("ColA (i32)", noInlineOutput);
            }
        }

        Pl.Config.SetTableRows(50);
        Assert.Equal("50", Pl.Config["POLARS_FMT_MAX_ROWS"]);

        Pl.Config.RestoreDefaults();
    }
    [Fact]
    [Trait("Config", "VisualDetailsFormatting")]
    public void Test_Config_VisualDetailsFormatting_Coverage()
    {
        Pl.Config.RestoreDefaults();

        var df = DataFrame.FromColumns(new
        {
            Name = new[] { "a", "b", "c" },
            Age = new[] { 20, 25, 30 }
        });

        using (Pl.Config.SetTableWidthChars(-1).BeginScope())
        {

            using (Pl.Config.SetTableDataFrameShapeBelow(true).BeginScope())
            {
                Assert.Equal("1", Pl.Config["POLARS_FMT_TABLE_DATAFRAME_SHAPE_BELOW"]);

                string shapeBelowOutput = df.ToString().Trim();

                Assert.False(shapeBelowOutput.StartsWith("shape:"));

                Assert.EndsWith("(3, 2)", shapeBelowOutput);
            }

            using (Pl.Config.SetTableDataFrameShapeBelow(false).BeginScope())
            {
                Assert.Equal("0", Pl.Config["POLARS_FMT_TABLE_DATAFRAME_SHAPE_BELOW"]);

                string shapeAboveOutput = df.ToString().Trim();
                Assert.StartsWith("shape:", shapeAboveOutput);
            }

            using (Pl.Config.SetTableHideColumnDataTypes(true).BeginScope())
            {
                Assert.Equal("1", Pl.Config["POLARS_FMT_TABLE_HIDE_COLUMN_DATA_TYPES"]);

                string noTypesOutput = df.ToString();

                Assert.DoesNotContain("str", noTypesOutput);
                Assert.DoesNotContain("i64", noTypesOutput);
            }

            using (Pl.Config.SetTableHideColumnNames(true).BeginScope())
            {
                Assert.Equal("1", Pl.Config["POLARS_FMT_TABLE_HIDE_COLUMN_NAMES"]);

                string noNamesOutput = df.ToString();

                Assert.DoesNotContain("Name", noNamesOutput);
                Assert.DoesNotContain("Age", noNamesOutput);
            }

            using (Pl.Config.SetTableHideDataTypeSeparator(true).BeginScope())
            {
                Assert.Equal("1", Pl.Config["POLARS_FMT_TABLE_HIDE_COLUMN_SEPARATOR"]);

                string noSepOutput = df.ToString();

                Assert.DoesNotContain("---", noSepOutput);
            }

            using (Pl.Config.SetTableHideDataTypeSeparator(false).BeginScope())
            {
                Assert.Equal("0", Pl.Config["POLARS_FMT_TABLE_HIDE_COLUMN_SEPARATOR"]);
                string hasSepOutput = df.ToString();
                Assert.Contains("---", hasSepOutput);
            }
        }

        Pl.Config.SetTableHideColumnNames(false);
        Assert.Equal("0", Pl.Config["POLARS_FMT_TABLE_HIDE_COLUMN_NAMES"]);

        Pl.Config.RestoreDefaults();
    }
    [Fact]
    [Trait("Config", "SingletonGhostContamination")]
    public void Test_Config_Singleton_Snapshot_Isolation()
    {
        Pl.Config.RestoreDefaults();

        try
        {
            Pl.Config.SetFloatPrecision(9);

            Assert.Equal("9", Pl.Config["float_precision"]);

            using (Pl.Config.SetTableRows(3).BeginScope())
            {
                var currentStatus = Pl.Config.Status(ifSet: true);

                Assert.Equal("3", currentStatus["POLARS_FMT_MAX_ROWS"]);
                Assert.Equal("9", currentStatus["float_precision"]);
            }

            var postStatus = Pl.Config.Status(ifSet: true);

            Assert.DoesNotContain("POLARS_FMT_MAX_ROWS", postStatus.Keys);

            Assert.Equal("9", Pl.Config["float_precision"]);
        }
        finally
        {
            Pl.Config.RestoreDefaults();
        }
    }

    [Fact]
    [Trait("Config", "LegacyEnvironment")]
    public void Test_Config_Polars_Environment_Names_Reach_Owning_Projects()
    {
        using (Pl.Config.SetUseRelationalNulls(false).BeginScope())
        {
            Environment.SetEnvironmentVariable("POLARS_USE_RELATIONAL_NULLS", "1");
            Environment.SetEnvironmentVariable("POLARS_NET_PREFETCH_SIZE", "7");

            NET.Core.Config.CoreConfig.ImportLegacyEnvironment();
            NET.Core.Linq.PolarsRuntimeConfig.ImportLegacyEnvironment();

            Assert.True(global::Kaminari.Samidare.Config.SamidareConfig.UseRelationalNulls);
            Assert.Equal(7, global::Kaminari.Sazanami.Concurrency.PrefetchOptions.DefaultBufferSize);
        }

        Assert.False(global::Kaminari.Samidare.Config.SamidareConfig.UseRelationalNulls);
    }

    [Fact]
    [Trait("Config", "Scope")]
    public void Test_Config_Scope_Restores_Settings_Saved_Only_As_Environment()
    {
        int prefetchBefore = global::Kaminari.Sazanami.Concurrency.PrefetchOptions.DefaultBufferSize;
        var cacheBefore = global::Kaminari.Samidare.Config.SamidareConfig.QueryCacheCapacity;

        using (var config = Pl.Config.SetQueryCacheCapacity(77).BeginScope())
        {
            Pl.Config["prefetch_buffer_size"] = "9";
            Assert.Equal(9, global::Kaminari.Sazanami.Concurrency.PrefetchOptions.DefaultBufferSize);
            Assert.Equal(77, global::Kaminari.Samidare.Config.SamidareConfig.QueryCacheCapacity);
        }

        Assert.Equal(prefetchBefore, global::Kaminari.Sazanami.Concurrency.PrefetchOptions.DefaultBufferSize);
        Assert.Equal(cacheBefore, global::Kaminari.Samidare.Config.SamidareConfig.QueryCacheCapacity);
    }

    [Fact]
    [Trait("Config", "ClientEvaluationPolicy")]
    public void Test_Config_ClientEvaluationPolicy()
    {
        Pl.Config.RestoreDefaults();

        try
        {
            // 1. Default should be Strict
            Assert.Equal(ClientEvaluationPolicy.Strict, Pl.Config.ClientEvaluationPolicy);

            // 2. Set to Warn via fluent API
            Pl.Config.SetClientEvaluationPolicy(ClientEvaluationPolicy.Warn);
            Assert.Equal(ClientEvaluationPolicy.Warn, Pl.Config.ClientEvaluationPolicy);
            Assert.Equal("warn", Pl.Config["POLARS_CLIENT_EVAL"]);
            Assert.Equal("warn", Pl.Config.Status(ifSet: true)["client_evaluation_policy"]);

            // 3. Test scope isolation
            using (Pl.Config.SetClientEvaluationPolicy(ClientEvaluationPolicy.Allow).BeginScope())
            {
                Assert.Equal(ClientEvaluationPolicy.Allow, Pl.Config.ClientEvaluationPolicy);
                Assert.Equal("allow", Pl.Config["POLARS_CLIENT_EVAL"]);
            }

            // Scope exited, should revert to Warn
            Assert.Equal(ClientEvaluationPolicy.Warn, Pl.Config.ClientEvaluationPolicy);

            // 4. Test exception formatting
            var ex = new PolarsPushdownException(
                stage: "Where",
                expressionText: "(x.Score + CustomFunc(x.Id)) > 100",
                unsupportedFeature: "CustomFunc(x.Id)");

            Assert.Equal("Where", ex.Stage);
            Assert.Equal("(x.Score + CustomFunc(x.Id)) > 100", ex.ExpressionText);
            Assert.Equal("CustomFunc(x.Id)", ex.UnsupportedFeature);
            Assert.Contains("[PolarsPushdownException]", ex.Message);
            Assert.Contains("Stage: Where", ex.Message);
            Assert.Contains("Unsupported Feature: CustomFunc(x.Id)", ex.Message);
        }
        finally
        {
            Pl.Config.RestoreDefaults();
        }
    }

    [Fact]
    [Trait("Config", "AotSafeReflectionDisabled")]
    public void Test_Config_ReflectionDisabled_InstantiatesAndSavesWithoutException()
    {
        AppContext.SetSwitch("System.Text.Json.JsonSerializer.IsReflectionEnabledByDefault", false);
        try
        {
            var config = new PolarsConfig();
            Assert.NotNull(config);

            string saved = config.Save(ifSet: false);
            Assert.NotEmpty(saved);

            config.Load(saved);

            using (config.SetTableRows(42).BeginScope())
            {
                Assert.Equal("42", config["POLARS_FMT_MAX_ROWS"]);
            }
        }
        finally
        {
            AppContext.SetSwitch("System.Text.Json.JsonSerializer.IsReflectionEnabledByDefault", true);
            Pl.Config.RestoreDefaults();
        }
    }
}
