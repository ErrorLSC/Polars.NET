using System.Text;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.IO;

namespace Seseragi.Files.Tests;

/// <summary>
/// The JSON the file formats and stores read (tree API pages, name mappings, Avro schemas and defaults) read with
/// Sazanami's JSON readers: what a JSON document reader made of it, and what moved on purpose (values kept as written,
/// refusals that name the problem).
/// </summary>
public class FilesJsonReadTests
{
    // ------------------------------------------------------------------
    // The Hugging Face tree API
    // ------------------------------------------------------------------

    [Fact]
    public void A_tree_page_lists_its_files_with_their_sizes()
    {
        List<(string Path, long Size)> files = HuggingFaceFileStore.Files(Encoding.UTF8.GetBytes("""
            [{"type":"directory","path":"data","size":0},
             {"type":"file","oid":"x","size":12,"path":"a.parquet"},
             {"type":"file","path":"b\u002eparquet","size":1,"lfs":{"oid":"y","size":5000000000,"pointerSize":134}},
             {"type":"file","path":"c.parquet","size":3,"lfs":null},
             {"type":"file","path":"d.parquet","size":7,"size":8},
             {"type":5,"path":"odd","size":1}]
            """));
        Assert.Equal([("a.parquet", 12L), ("b.parquet", 5_000_000_000L), ("c.parquet", 3L), ("d.parquet", 8L)], files);
        Assert.Empty(HuggingFaceFileStore.Files(" [ ] "u8));
    }

    [Theory]
    [InlineData("")]                                                            // an empty body
    [InlineData("""{"error":"x"}""")]                                         // not a list
    [InlineData("""[{"type":"file","path":"a","size":1}""")]                  // cut after an entry
    [InlineData("""[{"type":"file","path":"a","size":1},{"type":"fi""")]      // cut inside an entry
    [InlineData("""[{"type":"file","path":"a","size":1}] x""")]               // text after the list
    [InlineData("""[1]""")]                                                     // an entry that is no object
    [InlineData("""[{"type":"file","size":1}]""")]                            // a file without its path
    [InlineData("""[{"type":"file","path":null,"size":1}]""")]
    [InlineData("""[{"type":"file","path":"a"}]""")]                          // nor its size
    [InlineData("""[{"type":"file","path":"a","size":"1"}]""")]
    [InlineData("""[{"type":"file","path":"a","size":1.5}]""")]
    public void A_tree_page_that_cannot_be_read_is_refused(string page) =>
        Assert.IsType<Kaminari.Sazanami.Network.HttpAnswerException>(
            Record.Exception(() => HuggingFaceFileStore.Files(Encoding.UTF8.GetBytes(page))), exactMatch: false);

    // ------------------------------------------------------------------
    // Name mappings
    // ------------------------------------------------------------------

    [Fact]
    public void A_name_mapping_keeps_the_last_of_a_member_given_twice()
    {
        NameMapping mapping = NameMapping.Parse("""
            [{"field-id":1,"names":["a","\u0062"],"field-id":2},
             {"names":["s"],"fields":[{"field-id":3,"names":["x"]}],"fields":null},
             {"field-id":null,"names":[]}]
            """);
        Assert.Equal((2, "a,b"), (mapping.Fields[0].FieldId, string.Join(",", mapping.Fields[0].Names)));
        Assert.Null(mapping.Fields[1].Fields); // the last "fields" is null
        Assert.Null(mapping.Fields[2].FieldId);
    }

    [Theory]
    [InlineData("""[{"names":["a"]}] x""", "not valid JSON")]
    [InlineData("""[{"names":["a"]}""", "not valid JSON")]
    [InlineData("""[{"names":["\uD800"]}]""", "not valid JSON")] // a lone surrogate (was an InvalidOperationException)
    [InlineData("""{"names":["a"]}""", "not a JSON array")]
    [InlineData("""[{"field-id":2147483648,"names":["a"]}]""", "not an integer")]
    [InlineData("""[{"field-id":"1","names":["a"]}]""", "not an integer")]
    [InlineData("""[{"names":"a"}]""", "no names array")]
    [InlineData("""[{"names":[1]}]""", "not a string")]
    [InlineData("""[{"names":["s"],"fields":{}}]""", "The entries of 's' are not a JSON array")]
    public void A_name_mapping_that_cannot_be_read_is_refused(string json, string message) =>
        Assert.Contains(message, Assert.Throws<FormatException>(() => NameMapping.Parse(json)).Message);

    // ------------------------------------------------------------------
    // Avro schemas, attributes and defaults
    // ------------------------------------------------------------------

    private const string RecordJson = """
        {"type":"record","name":"r","x-attr":{ "a" : [1, "\u00e9"] },"fields":[
          {"name":"s","type":"string","default":"caf\u00e9","order":"ignore"},
          {"name":"n","type":["null","long"],"default":null},
          {"name":"f","type":"float","default":1.50E1,"field-id":"7"},
          {"name":"m","type":{"type":"map","values":"int"},"default":{"k":1,"k":2}}]}
        """;

    [Fact]
    public void Avro_attributes_and_defaults_are_kept_as_written_and_written_back_so()
    {
        var record = (AvroRecordSchema)AvroSchema.Parse(RecordJson);
        Assert.Equal("""{ "a" : [1, "\u00e9"] }""", record.Properties["x-attr"]);
        Assert.Equal(["\"caf\\u00e9\"", "null", "1.50E1", """{"k":1,"k":2}"""], record.Fields.Select(f => f.DefaultJson));
        Assert.Equal("\"ignore\"", record.Fields[0].Properties["order"]);
        Assert.Equal(7, record.Fields[2].FieldId); // an id written as a string
        string written = record.ToJson();
        Assert.Contains("""
            "x-attr":{ "a" : [1, "\u00e9"] }
            """.Trim(), written);
        Assert.Contains("\"default\":1.50E1", written);
        var back = (AvroRecordSchema)AvroSchema.Parse(written);
        Assert.Equal(record.Fields.Select(f => f.DefaultJson), back.Fields.Select(f => f.DefaultJson));
        Assert.Equal(record.CanonicalJson, back.CanonicalJson);
    }

    [Fact]
    public void A_schema_in_a_file_header_is_read_to_its_end_and_a_schema_text_must_be_whole()
    {
        byte[] header = Encoding.UTF8.GetBytes("\"long\"\0\0 padding");
        Assert.Equal(AvroType.Long, AvroSchema.Parse(header).Type); // as Avro's own parsers read a header's schema
        Assert.Throws<AvroFormatException>(() => AvroSchema.Parse("\"long\" x"));
        Assert.Contains("not valid JSON", Assert.Throws<AvroFormatException>(() => AvroContainer.ParseSchema(Encoding.UTF8.GetBytes("{\"type\":"))).Message);
    }

    [Theory]
    [InlineData("""{"type":"record","name":1,"fields":[]}""", "name must be a string")]           // was an InvalidOperationException
    [InlineData("""{"type":"record","name":"r","fields":[1]}""", "is not an object")]
    [InlineData("""{"type":"record","name":"r","fields":[{"name":null,"type":"int"}]}""", "field name must be a string")]
    [InlineData("""{"type":"enum","name":"e","symbols":["a",1]}""", "symbol must be a string")]
    [InlineData("""{"type":"fixed","name":"f","size":"4"}""", "non-negative size")]
    [InlineData("""{"type":"enum","name":"e","symbols":["\uD800"]}""", "Invalid Avro schema")]   // a lone surrogate
    [InlineData("""12""", "not Number")]
    [InlineData("""true""", "not True")]
    [InlineData("""{"name":"x"}""", "needs a \"type\"")]
    public void A_schema_that_cannot_be_read_is_an_AvroFormatException(string json, string message) =>
        Assert.Contains(message, Assert.Throws<AvroFormatException>(() => AvroSchema.Parse(json)).Message);

    [Fact]
    public void A_decimal_whose_precision_is_no_integer_is_no_decimal()
    {
        AvroSchema bytes = AvroSchema.Parse("""{"type":"bytes","logicalType":"decimal","precision":"5","scale":2}""");
        Assert.Equal(AvroLogicalKind.None, bytes.Logical); // was an InvalidOperationException
        Assert.Equal("\"5\"", bytes.Properties["precision"]);
    }

    [Theory]
    [InlineData("\"long\"", "5", "0A")]
    [InlineData("[\"null\",\"string\"]", "null", "00")]
    [InlineData("[\"null\",\"string\"]", "\"\\u00e9\"", "0204C3A9")]
    [InlineData("\"bytes\"", "\"\\u00ff\\u0000\"", "04FF00")]
    [InlineData("{\"type\":\"map\",\"values\":\"int\"}", "{\"a\":1,\"a\":2}", "04026102026104" + "00")] // every member, in order
    [InlineData("{\"type\":\"array\",\"items\":\"boolean\"}", "[true,false]", "04010000")]
    [InlineData("{\"type\":\"record\",\"name\":\"q\",\"fields\":[{\"name\":\"x\",\"type\":\"int\",\"default\":3},{\"name\":\"y\",\"type\":\"int\"}]}", "{\"y\":1,\"y\":2}", "0604")] // a field's own default; the last y
    public void A_field_default_is_encoded_for_its_type(string schema, string json, string hex)
    {
        AvroField field = AvroField.Required("d", AvroSchema.Parse(schema), defaultJson: json);
        Assert.Equal(hex, Convert.ToHexString(AvroDefaults.Encode(field.Schema, field.DefaultJson!, "d")));
    }

    [Theory]
    [InlineData("\"int\"", "2147483648", "does not match its type")]
    [InlineData("\"int\"", "1.0", "does not match its type")]
    [InlineData("\"float\"", "1e39", "within float's range")]
    [InlineData("\"bytes\"", "\"\\u0100\"", "code points 0-255")]
    [InlineData("\"int\"", "1 2", "not valid JSON")]
    public void A_default_that_does_not_fit_its_type_is_refused(string schema, string json, string message) =>
        Assert.Contains(message, Assert.Throws<ArgumentException>(() => AvroField.Required("d", AvroSchema.Parse(schema), defaultJson: json)).Message);

    [Fact]
    public void Attributes_given_as_JSON_text_are_checked_and_kept_without_the_white_space_around_them()
    {
        AvroField field = AvroField.Required("x", AvroSchema.Int, properties: [("order", "  \"ignore\" "), ("x-n", "[1, 2]")]);
        Assert.Equal(["\"ignore\"", "[1, 2]"], (string[])[field.Properties["order"], field.Properties["x-n"]]);
        Assert.Throws<ArgumentException>(() => AvroField.Required("x", AvroSchema.Int, properties: [("order", "ignore")]));
        Assert.True(AvroSchema.TimestampMicros(adjustToUtc: false).AdjustToUtc is false);
    }
}
