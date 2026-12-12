using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Storage;

namespace Seseragi.Lakehouse.Tests;

/// <summary>Paths are plain text to a file system; a Delta log's are encoded, and decoded once where they are read.</summary>
public class StorageLocationsTests
{
    [Theory]
    [InlineData("p=a b/x.parquet", "p=a%20b/x.parquet")]
    [InlineData("p=a%41#b?/x.parquet", "p=a%2541%23b%3F/x.parquet")]
    [InlineData("p=1+1=2/東.parquet", "p=1%2B1=2/%E6%9D%B1.parquet")]
    public void A_relative_path_is_encoded_as_a_log_writes_it(string plain, string encoded)
    {
        Assert.Equal(encoded, StorageLocations.Encode(plain));
        Assert.Equal(plain, Uri.UnescapeDataString(encoded));
    }

    [Theory]
    [InlineData("/tmp/so urce#%41", "file:/tmp/so%20urce%23%2541")]
    [InlineData("file:///tmp/a b", "file:/tmp/a%20b")]
    [InlineData("file:/tmp/a%41", "file:/tmp/a%2541")]
    [InlineData("C:\\data\\a b", "file:/C:/data/a%20b")]
    [InlineData("s3://bucket/dir a/t%41#", "s3://bucket/dir%20a/t%2541%23")]
    [InlineData("s3://bucket", "s3://bucket")]
    // As java.net.URI quotes a path (Spark's clone of such a source writes the same): punctuation and letters stay.
    [InlineData("/t (c)+a@b,c;d&e'f!g$中\u3000x", "file:/t%20(c)+a@b,c;d&e'f!g$中%E3%80%80x")]
    [InlineData("/a?b[c]{d}|e^f`g\"h<i>", "file:/a%3Fb%5Bc%5D%7Bd%7D%7Ce%5Ef%60g%22h%3Ci%3E")]
    public void An_absolute_location_is_quoted_as_Spark_names_a_file_outside_the_table(string plain, string encoded) =>
        Assert.Equal(encoded, StorageLocations.EncodeAbsolute(plain));

    [Theory]
    [InlineData("file:/t/", "/t")]
    [InlineData("file:///t", "/t")]
    [InlineData("file://host/t/x", "/t/x")]
    [InlineData("FILE:/t", "/t")]
    [InlineData("file:/C:/data/", "C:/data")]
    [InlineData("file:///", "/")]
    [InlineData(" s3://b/t/ ", "s3://b/t")]
    [InlineData("/t//", "/t")]
    public void Locations_compare_as_their_local_paths(string location, string comparable)
    {
        Assert.Equal(comparable, StorageLocations.Comparable(location));
        // Iceberg's path tables place a file under its table by them.
        if (comparable != "/") Assert.Equal("data/a", Kaminari.Seseragi.Lakehouse.Iceberg.Writing.PathTables.Relative(location.Trim().TrimEnd('/') + "/data/a", comparable));
    }

    [Theory]
    [InlineData("file:/tmp/a%41 #b", "/tmp/a%41 #b")]
    [InlineData("file:///tmp/a%41 #b", "/tmp/a%41 #b")]
    [InlineData("file://host/tmp/x", "/tmp/x")]
    [InlineData("file:/C:/data/x", "C:/data/x")]
    public void A_file_uri_is_its_local_path_nothing_decoded(string uri, string local) => Assert.Equal(local, StorageLocations.LocalPathOf(uri));

    [Theory]
    [InlineData("s3://bucket/x", true)]
    [InlineData("file:/tmp/x", true)]
    [InlineData("FILE:///tmp/x", true)]
    [InlineData("/tmp/x", true)]
    [InlineData("p=a/x.parquet", false)]
    [InlineData("p=file:x/y", false)]
    public void Absolute_paths_are_told_from_relative_ones(string path, bool absolute) => Assert.Equal(absolute, StorageLocations.IsAbsolute(path));

    [Fact]
    public void The_local_file_system_reads_plain_absolute_paths()
    {
        string dir = Path.Combine(Path.GetTempPath(), $"seseragi odd %41#{Guid.NewGuid():N}");
        Directory.CreateDirectory(dir);
        try
        {
            string file = Path.Combine(dir, "a%2541 #b.bin");
            File.WriteAllBytes(file, [1, 2, 3]);
            var fs = new LocalFileSystem(Path.Combine(dir, "table"));
            foreach (string path in (string[])[file, "file:" + file, "file://" + file])
            {
                using FileBytes? bytes = fs.ReadFile(path);
                Assert.Equal([1, 2, 3], bytes!.Span.ToArray());
            }
            Assert.Null(fs.ReadFile(StorageLocations.EncodeAbsolute(file))); // encoded, it names another file
            Assert.Throws<NotSupportedException>(() => fs.ReadFile("s3://bucket/x"));
        }
        finally
        {
            Directory.Delete(dir, true);
        }
    }
}
