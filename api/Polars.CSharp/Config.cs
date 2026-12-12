using Polars.NET.Core.Wrappers;
using Polars.NET.Core.Config;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Linq;

namespace Polars.CSharp;

/// <summary>
/// Represents a lightweight scope that manages the lifecycle of local configuration changes.
/// Stores a backup snapshot of the system state upon creation and restores it when disposed,
/// preventing side effects from leaking outside the scope.
/// </summary>
public sealed class PolarsConfigScope(string backupPayload) : IDisposable
{
    private string? _backupPayload = backupPayload;
    /// <summary>
    /// Closes the scope, restoring the global and Rust environment states 
    /// back to the initial snapshot captured before the scope was entered.
    /// </summary>
    public void Dispose()
    {
        if (_backupPayload != null)
        {
            PolarsRuntimeConfig.Load(_backupPayload);

            _backupPayload = null;
        }
        GC.SuppressFinalize(this);
    }
}
/// <summary>
/// Config for Polars.NET
/// </summary>
public sealed class PolarsConfig
{
    private readonly string _snapshotBeforeChain;
    /// <summary>
    /// Create a new PolarsConfig instance.
    /// </summary>
    public PolarsConfig()
    {
        _snapshotBeforeChain = PolarsRuntimeConfig.Save(ifSet: false);
    }
    private PolarsConfig Apply(Action applyAction)
    {
        applyAction();
        PolarsWrapper.ReloadEnvVarAll();
        return this;
    }
    /// <summary>
    /// Activates this config profile by backing up the current global state and applying overrides.
    /// </summary>
    public PolarsConfigScope BeginScope() => new(_snapshotBeforeChain);
    /// <summary>
    /// Save the current set of Config options as a JSON string.
    /// </summary>
    /// <param name="ifSet">By default this will save the state of all configuration options;
    ///  set to False to save only those that have been set to a non-default value.</param>
    public string Save(bool ifSet = false) => PolarsRuntimeConfig.Save(ifSet);

    /// <summary>
    /// Save the current set of Config options as a JSON file.
    /// </summary>
    public void SaveToFile(string path, bool ifSet = false) => PolarsRuntimeConfig.SaveToFile(path, ifSet);

    /// <summary>
    /// Load (and set) previously saved Config options from a JSON string.
    /// </summary>
    public void Load(string cfgJson) => PolarsRuntimeConfig.Load(cfgJson);

    /// <summary>
    /// Load (and set) previously saved Config options from file.
    /// </summary>
    public void LoadFromFile(string path) => PolarsRuntimeConfig.LoadFromFile(path);

    /// <summary>
    /// Reset all polars Config settings to their default state.
    /// </summary>
    public void RestoreDefaults() => PolarsRuntimeConfig.RestoreDefaults();

    /// <summary>
    /// Show the current state of all Config variables in the environment as a dict.
    /// </summary>
    /// <param name="ifSet">By default this will show the state of all Config environment variables. 
    /// change this to True to restrict the returned dictionary to include only those that have been set to a specific value.</param>
    /// <param name="envOnly">Include only Config environment variables in the output; some options (such as “set_fmt_float”) are set directly, not via an environment variable.</param>
    public Dictionary<string, string?> Status(bool ifSet = false, bool envOnly = false)
        => PolarsRuntimeConfig.GetState(ifSet, envOnly);

    // ========================================================
    // Indexer
    // ========================================================

    /// <summary>
    /// string style = cfg["decimal_separator"];
    /// </summary>
    public string? this[string key]
    {
        get
        {
            var currentStatus = Status(ifSet: false, envOnly: false);
            if (currentStatus.TryGetValue(key, out var val)) return val;
            if (currentStatus.TryGetValue(key.ToLowerInvariant(), out var valLower)) return valLower;
            return null;
        }
        set
        {
            if (string.IsNullOrEmpty(key)) return;

            string normalizedKey = key.Trim();
            string lowerKey = normalizedKey.ToLowerInvariant();

            Apply(() =>
            {
                if (lowerKey is "decimal_separator" or "thousands_separator" or "float_precision" or "float_format" or "prefetch_buffer_size" or "trim_decimal_zeros" or "client_evaluation_policy")
                {
                    switch (lowerKey)
                    {
                        case "decimal_separator":
                            CoreConfig.DecimalSeparator = string.IsNullOrEmpty(value) ? null : value[0];
                            break;
                        case "thousands_separator":
                            CoreConfig.ThousandsSeparator = string.IsNullOrEmpty(value) ? null : value[0];
                            break;
                        case "float_precision":
                            CoreConfig.FloatPrecision = int.TryParse(value, out int prec) ? prec : null;
                            break;
                        case "float_format":
                            CoreConfig.FloatFormat = Enum.TryParse<PlFloatFormat>(value, out var fmt) ? fmt : null;
                            break;
                        case "prefetch_buffer_size":
                            if (int.TryParse(value, out int pbSize)) CoreConfig.DefaultPrefetchBufferSize = pbSize;
                            break;
                        case "trim_decimal_zeros":
                            if (value == null)
                            {
                                CoreConfig.TrimDecimalZeros = null;
                            }
                            else
                            {
                                string cleanVal = value.Trim().ToLowerInvariant();

                                if (cleanVal is "1" or "true")
                                {
                                    CoreConfig.TrimDecimalZeros = true;
                                }
                                else if (cleanVal is "0" or "false")
                                {
                                    CoreConfig.TrimDecimalZeros = false;
                                }
                                else
                                {
                                    CoreConfig.TrimDecimalZeros = null;
                                }
                            }
                            break;
                        case "client_evaluation_policy":
                            if (string.IsNullOrEmpty(value))
                                PolarsRuntimeConfig.ClientEvaluationPolicy = ClientEvaluationPolicy.Strict.ToNative();
                            else if (Enum.TryParse<ClientEvaluationPolicy>(value, ignoreCase: true, out var pol))
                                PolarsRuntimeConfig.ClientEvaluationPolicy = pol.ToNative();
                            break;
                        case "disallow_udf_pushdown":
                            PolarsRuntimeConfig.DisallowUdfPushdown = value is "1" or "true" or "TRUE" or "True";
                            break;
                        case "allow_unstable_ordering":
                            PolarsRuntimeConfig.AllowUnstableOrdering = value is "1" or "true" or "TRUE" or "True";
                            break;
                        case "use_relational_nulls":
                            PolarsRuntimeConfig.UseRelationalNulls = value is "1" or "true" or "TRUE" or "True";
                            break;
                    }
                }
                else
                {
                    PolarsWrapper.SetEnvVar(normalizedKey, value);
                }
            });
        }
    }

    /// <summary>
    /// Gets whether pushing down managed UDF callbacks is disallowed.
    /// Default is false (UDF pushdown is allowed).
    /// </summary>
    public bool DisallowUdfPushdown => PolarsRuntimeConfig.DisallowUdfPushdown;

    /// <summary>
    /// Gets whether LINQ orderings may be executed as unstable sorts.
    /// Default is false (orderings are stable, as in LINQ to Objects).
    /// </summary>
    public bool AllowUnstableOrdering => PolarsRuntimeConfig.AllowUnstableOrdering;

    /// <summary>
    /// Gets whether LINQ comparisons use relational (SQL) null semantics.
    /// Default is false (C# null semantics, as in LINQ to Objects).
    /// </summary>
    public bool UseRelationalNulls => PolarsRuntimeConfig.UseRelationalNulls;

    /// <summary>
    /// Gets the current client-side evaluation policy.
    /// </summary>
    public ClientEvaluationPolicy ClientEvaluationPolicy => PolarsRuntimeConfig.ClientEvaluationPolicy.ToApi();
    /// <summary>
    /// Inject Environment var to Rust
    /// </summary>
    public static void SetEnvVar(string key, string value)
    {
        PolarsWrapper.SetEnvVar(key, value);
        PolarsWrapper.ReloadEnvVar(key);
    }
    /// <summary>
    /// Inject Environment var to Rust by KeyValuePair
    /// </summary>
    /// <param name="variables">Collection or dictionary contains environment var keyvalue pair. </param>
    public static void SetEnvVars(IEnumerable<KeyValuePair<string, string>> variables)
    {
        ArgumentNullException.ThrowIfNull(variables);

        foreach (var kvp in variables)
        {
            PolarsWrapper.SetEnvVar(kvp.Key, kvp.Value);
        }

        PolarsWrapper.ReloadEnvVarAll();
    }
    /// <summary>
    /// Inject Environment var to Rust by KeyValuePair tuple
    /// </summary>
    public static void SetEnvVars(params (string Key, string Value)[] variables)
    {
        if (variables == null || variables.Length == 0) return;

        foreach (var (key, value) in variables)
        {
            PolarsWrapper.SetEnvVar(key, value);
        }

        PolarsWrapper.ReloadEnvVarAll();
    }
    /// <summary>
    /// Use ASCII characters to display table outlines.
    /// Set False to revert to the standard UTF8_FULL_CONDENSED formatting style.
    /// </summary>
    public PolarsConfig SetAsciiTables(bool? active = true)
    {
        Apply(() => CoreConfig.AsciiTables = active);
        return this;
    }

    /// <summary>
    /// Set the decimal separator character.
    /// </summary>
    /// <param name="separator">Character to use as the decimal separator. Set to None to revert to the default ('.').</param>
    public PolarsConfig SetDecimalSeparator(char? separator = null)
    {
        Apply(() => CoreConfig.DecimalSeparator = separator);
        return this;
    }
    /// <summary>
    /// Configures the thousands separator with a shortcut boolean.
    /// </summary>
    /// <param name="useDefaultFormat">
    /// If true, applies standard English format: sets thousands separator to ',' and decimal separator to '.'.
    /// If false, clears the thousands separator.
    /// </param>
    public PolarsConfig SetThousandsSeparator(bool useDefaultFormat)
    {
        return Apply(() =>
        {
            if (useDefaultFormat)
            {
                CoreConfig.DecimalSeparator = '.';
                CoreConfig.ThousandsSeparator = ',';
            }
            else
            {
                CoreConfig.ThousandsSeparator = null;
            }
        });
    }

    /// <summary>
    /// Configures the thousands separator with a specific single character.
    /// Set to null to clear/reset the separator.
    /// </summary>
    public PolarsConfig SetThousandsSeparator(char? separator = null)
    {
        Apply(() => CoreConfig.ThousandsSeparator = separator);
        return this;
    }
    /// <summary>
    /// Strip trailing zeros from Decimal data type values.
    /// </summary>
    /// <param name="active">Enable stripping of trailing ‘0’ characters from Decimal values.</param>
    public PolarsConfig SetTrimDecimalZeros(bool? active = true)
    {
        Apply(() => CoreConfig.TrimDecimalZeros = active);
        return this;
    }
    /// <summary>
    /// Set which engine to use by default.
    /// </summary>
    /// <param name="engine">The default execution engine Polars will attempt to use when calling .Collect(). 
    /// However, the query is not guaranteed to execute with the specified engine.</param>
    public PolarsConfig SetEngineAffinity(Engine? engine = null)
    {
        Apply(() => CoreConfig.EngineAffinity = engine?.ToNative());
        return this;
    }
    /// <summary>
    /// Control the number of decimal places displayed for floating point values.
    /// </summary>
    /// <param name="precision">Number of decimal places to display; set to None to revert to the default/standard behaviour.</param>
    public PolarsConfig SetFloatPrecision(int? precision = null)
    {
        Apply(() => CoreConfig.FloatPrecision = precision);
        return this;
    }
    /// <summary>
    /// Control how floating point values are displayed.
    /// </summary>
    /// <param name="format">How to format floating point numbers</param>
    public PolarsConfig SetFormatFloat(FloatFormat? format = FloatFormat.Mixed)
    {
        Apply(() => CoreConfig.FloatFormat = format?.ToNative());
        return this;
    }
    /// <summary>
    /// Set the number of characters used to display string values.
    /// </summary>
    /// <param name="n">Number of characters to display.</param>
    public PolarsConfig SetFormatStringLength(int? n)
    {
        Apply(() => CoreConfig.StringLength = n);
        return this;
    }
    /// <summary>
    /// Set the number of elements to display for List values.
    /// Empty lists will always print “[]”. 
    /// <para>Negative values will result in all values being printed.</para> 
    /// <para>A value of 0 will always “[…]” for lists with contents. </para> 
    /// A value of 1 will print only the final item in the list.
    /// </summary>
    /// <param name="n">Number of values to display.</param>
    public PolarsConfig SetFormatTableCellListLength(int? n)
    {
        Apply(() => CoreConfig.TableCellListLength = n);
        return this;
    }
    /// <summary>
    /// Overwrite chunk size used in streaming engine.
    /// <para>By default, the chunk size is determined by the schema and size of the thread pool. </para>
    /// For some datasets (esp. when you have large string elements) this can be too optimistic and lead to Out of Memory errors.
    /// </summary>
    /// <param name="size">Number of rows per chunk. Every thread will process chunks of this size.</param>
    public PolarsConfig SetStreamingChunkSize(ulong? size)
    {
        Apply(() => CoreConfig.StreamingChunkSize = size);
        return this;
    }
    /// <summary>
    /// Set the memory budget of the streaming engine in megabytes (1 MB = 1,000,000 bytes): when its data takes more,
    /// sorts, joins and group-bys spill to disk (<c>POLARS_OOC_SPILL_DIR</c>, else a <c>polars-&lt;user&gt;/spill</c>
    /// directory under <c>/var/tmp</c> on Linux, the temporary directory elsewhere). The budget that applies is the
    /// smaller of this and half the memory the process may use (a container's limit, or the machine's; the fraction is
    /// <c>POLARS_OOC_MEMORY_BUDGET_FRACTION</c>). As Python Polars' <c>Config.set_memory_budget</c>.
    /// </summary>
    /// <param name="mb">The budget in megabytes; null for the share of the memory alone.</param>
    public PolarsConfig SetMemoryBudget(ulong? mb)
    {
        Apply(() => CoreConfig.OOCMemoryBudgetMB = mb);
        return this;
    }
    /// <summary>
    /// Set table cell alignment.
    /// </summary>
    public PolarsConfig SetTableCellAlignment(Alignment? format)
    {
        Apply(() => CoreConfig.TableCellAlignment = format?.ToNative());
        return this;
    }
    /// <summary>
    /// Set table cell alignment for numeric columns.
    /// </summary>
    public PolarsConfig SetTableCellNumericAlignment(Alignment? format)
    {
        Apply(() => CoreConfig.TableCellNumericAlignment = format?.ToNative());
        return this;
    }
    /// <summary>
    /// Set the number of columns that are visible when displaying tables.
    /// </summary>
    /// <param name="n">Number of columns to display; if n is less than 0 (eg: -1), display all columns.</param>
    public PolarsConfig SetTableCols(int? n)
    {
        Apply(() => CoreConfig.TableMaxCols = n);
        return this;
    }
    /// <summary>
    /// Set the max number of rows used to draw the table (both Dataframe and Series).
    /// </summary>
    /// <param name="n">Number of rows to display; if n is less than 0 (eg: -1), display all rows (DataFrame) and all elements (Series).</param>
    public PolarsConfig SetTableRows(int? n)
    {
        Apply(() => CoreConfig.TableMaxRows = n);
        return this;
    }
    /// <summary>
    /// Display the data type next to the column name (to the right, in parentheses).
    /// </summary>
    public PolarsConfig SetTableColumnDataTypeInline(bool? active = true)
    {
        Apply(() => CoreConfig.TableColumnDataTypeInline = active);
        return this;
    }
    /// <summary>
    /// Configures whether Polars should run in verbose mode, printing query profiles and optimization decisions.
    /// </summary>
    public PolarsConfig SetVerbose(bool? verbose = true)
    {
        Apply(() => CoreConfig.Verbose = verbose);
        return this;
    }
    /// <summary>
    /// Print the DataFrame shape information below the data when displaying tables.
    /// </summary>
    public PolarsConfig SetTableDataFrameShapeBelow(bool? active = true)
    {
        Apply(() => CoreConfig.TableDataFrameShapeBelow = active);
        return this;
    }
    /// <summary>
    /// Sets the text/ASCII formatting style for outputting DataFrames.
    /// </summary>
    public PolarsConfig SetTableFormatting(TableFormatting? format = null, bool? roundedCorners = false)
    {
        Apply(() => CoreConfig.TableFormatting = (format?.ToNative(), roundedCorners));
        return this;
    }
    /// <summary>
    /// Hide table column data types (i64, f64, str etc.).
    /// </summary>
    public PolarsConfig SetTableHideColumnDataTypes(bool? active = true)
    {
        Apply(() => CoreConfig.TableHideColumnDataTypes = active);
        return this;
    }
    /// <summary>
    /// Hide table column names.
    /// </summary>
    public PolarsConfig SetTableHideColumnNames(bool? active = true)
    {
        Apply(() => CoreConfig.TableHideColumnNames = active);
        return this;
    }
    /// <summary>
    /// Hide the DataFrame shape information when displaying tables.
    /// </summary>
    public PolarsConfig SetTableHideDataFrameShape(bool? active = true)
    {
        Apply(() => CoreConfig.TableHideDataFrameShape = active);
        return this;
    }
    /// <summary>
    /// Hide the ‘—’ separator displayed between the column names and column types.
    /// </summary>
    public PolarsConfig SetTableHideDataTypeSeparator(bool? active = true)
    {
        Apply(() => CoreConfig.TableHideDataTypeSeparator = active);
        return this;
    }
    /// <summary>
    /// Set the maximum width of a table in characters.
    /// </summary>
    /// <param name="width">Maximum table width in characters; if n is less than 0 (eg: -1), display full width.</param>
    public PolarsConfig SetTableWidthChars(int? width)
    {
        Apply(() => CoreConfig.TableWidthChars = width);
        return this;
    }
    /// <summary>
    /// Set the maximum Retires for Delta Table operations.
    /// </summary>
    /// <param name="retries">Max retries for delta module</param>
    public PolarsConfig SetDeltaMaxRetries(int? retries)
    {
        Apply(() => CoreConfig.PolarsDeltaMaxRetry = retries);
        return this;
    }

    /// <summary>
    /// Set the maximum capacity for the LINQ Query Plan Cache.
    /// </summary>
    /// <param name="capacity">Maximum number of query plan templates to retain. Pass null to reset to default.</param>
    public PolarsConfig SetQueryCacheCapacity(int? capacity = 1024)
    {
        Apply(() => PolarsRuntimeConfig.QueryCacheCapacity = capacity);
        return this;
    }

    /// <summary>
    /// Enable or disable the LINQ Query Plan Cache globally.
    /// </summary>
    /// <param name="enabled">True to enable caching, false to disable, null to reset to default.</param>
    public PolarsConfig SetQueryCacheEnabled(bool? enabled = true)
    {
        Apply(() => PolarsRuntimeConfig.QueryCacheEnabled = enabled);
        return this;
    }

    /// <summary>
    /// Sets the client-side evaluation policy for operations or expressions that cannot be pushed down to the native Polars engine.
    /// </summary>
    /// <param name="policy">Policy mode: Strict (default), Warn, or Allow.</param>
    public PolarsConfig SetClientEvaluationPolicy(ClientEvaluationPolicy policy = ClientEvaluationPolicy.Strict)
    {
        Apply(() => PolarsRuntimeConfig.ClientEvaluationPolicy = policy.ToNative());
        return this;
    }

    /// <summary>
    /// Sets whether to disallow pushing down managed UDF callbacks (single/multi-column and regex UDFs)
    /// to the native Polars engine.
    /// Default is false (UDF pushdown is allowed).
    /// </summary>
    public PolarsConfig SetDisallowUdfPushdown(bool disallow = true)
    {
        Apply(() => PolarsRuntimeConfig.DisallowUdfPushdown = disallow);
        return this;
    }

    /// <summary>
    /// Sets whether LINQ orderings (OrderBy / ThenBy) may be executed as unstable sorts.
    /// Default is false: orderings are stable, as in LINQ to Objects. Allowing unstable sorts leaves the order of
    /// rows with equal sort keys unspecified (as with SQL ORDER BY) and lets the native engine drop the order of the
    /// rows beneath the sort, which can be markedly faster on join-heavy queries.
    /// </summary>
    public PolarsConfig SetAllowUnstableOrdering(bool allow = true)
    {
        Apply(() => PolarsRuntimeConfig.AllowUnstableOrdering = allow);
        return this;
    }

    /// <summary>
    /// Sets whether LINQ comparisons use relational (SQL) three-valued null semantics, as EF Core's
    /// <c>UseRelationalNulls()</c>.
    /// Default is false: <c>a == b</c> is true when both sides are null, a lifted <c>a &lt; b</c> is false when
    /// either side is null, and correlated subqueries match null keys, as in LINQ to Objects.
    /// With relational nulls a comparison with a null operand is null and correlated subqueries never match null
    /// keys. Explicit joins never match null keys under either setting.
    /// </summary>
    public PolarsConfig SetUseRelationalNulls(bool use = true)
    {
        Apply(() => PolarsRuntimeConfig.UseRelationalNulls = use);
        return this;
    }
}
