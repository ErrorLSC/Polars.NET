using System.Globalization;
using Kaminari.Samidare;
using Kaminari.Seseragi.Files.Csv;

namespace Kaminari.Sql;

/// <summary>What the options written in a text say: those of <c>COPY</c> and of the functions that read files. One given what it does not take fails with its place in the text.</summary>
internal static class SqlOptions
{
    /// <summary>The format of files by the extension of their path, behind that of a compression; null where it says none.</summary>
    public static string? FormatOf(string path, out bool tabs)
    {
        path = path.ToLowerInvariant();
        string extension = Path.GetExtension(path);
        if (extension is ".gz" or ".zst") extension = Path.GetExtension(Path.GetFileNameWithoutExtension(path));
        tabs = extension == ".tsv";
        return extension switch
        {
            ".parquet" => "parquet",
            ".csv" or ".tsv" => "csv",
            ".json" or ".ndjson" or ".jsonl" => "json",
            ".arrow" or ".ipc" or ".feather" => "arrow",
            ".avro" => "avro",
            ".orc" => "orc",
            ".xlsx" => "xlsx",
            // (Read, not written.)
            ".xlsb" or ".xls" or ".ods" => "workbook",
            _ => null,
        };
    }

    extension(SqlOptionText option)
    {
        public string One() => option.Values is [var only] ? only.Text : throw option.Wrong("takes one value");

        // (An option without a value is true.)
        public bool Truth() => option.Values.Length == 0 && option.Fields.Length == 0 || option.One().ToLowerInvariant() switch
        {
            "true" or "1" or "on" => true,
            "false" or "0" or "off" => false,
            var other => throw option.Wrong($"is true or false, not '{other}'"),
        };

        public int Whole(int least, int most) =>
            int.TryParse(option.One(), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int number) && number >= least && number <= most
                ? number
                : throw option.Wrong($"is a whole number from {least} to {most}, not '{option.One()}'");

        public char Character() => option.One() switch
        {
            [var one and not ('\r' or '\n')] when char.IsAscii(one) => one,
            "\\t" => '\t',
            var other => throw option.Wrong($"is one ASCII character, not '{other}'"),
        };

        /// <summary>An encoding by its name or the number of its code page.</summary>
        public CsvEncoding Encoding()
        {
            string name = option.One();
            try
            {
                return int.TryParse(name, NumberStyles.None, CultureInfo.InvariantCulture, out int page) ? page : name;
            }
            catch (ArgumentException e)
            {
                throw option.Wrong($"does not know '{name}'", e.Message);
            }
        }
    }
}
