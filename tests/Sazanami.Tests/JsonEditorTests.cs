using System.Text;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Json;

namespace Sazanami.Tests;

/// <summary><see cref="JsonEditor"/> over objects of so many members that they are looked up in a table, against a dictionary's answer, one text after another.</summary>
public class JsonEditorTests
{
    [Theory]
    [InlineData(5)]
    [InlineData(300)]
    public void ObjectsMergeAndDiffer_AsDictionariesDo(int members)
    {
        using JsonEditor editor = new();
        // Every third member goes, every third changes, the others stay; some are new.
        int[] stays = [.. Enumerable.Range(0, members).Where(static i => i % 3 == 2)], changes = [.. Enumerable.Range(0, members).Where(static i => i % 3 == 1)];
        string old = Object(Enumerable.Range(0, members).Select(static i => (i, $"[{i}]")));
        string patch = Object([.. Enumerable.Range(0, members).Where(static i => i % 3 == 0).Select(static i => (i, "null")), .. changes.Select(static i => (i, "{}")), (members, "1")]);
        string merged = Object([.. stays.Select(static i => (i, $"[{i}]")), .. changes.Select(static i => (i, "{}")), (members, "1")]);
        for (int round = 0; round < 2; round++)
        {
            Assert.Equal(merged, Made(JsonEdit.MergePatch, old, patch));
            Assert.Equal(patch, Made(JsonEdit.Difference, old, merged));
            Assert.Equal("""{"name 1":true}""", Made(JsonEdit.Compact, """ { "name 1" : true } """, "1"));
        }

        static string Object(IEnumerable<(int Name, string Value)> members) => $"{{{string.Join(',', members.Select(static m => $"\"name {m.Name}\":{m.Value}"))}}}";

        string Made(JsonEdit edit, string first, string second)
        {
            Assert.True(editor.First.TryRead(Encoding.UTF8.GetBytes(first)) && editor.Second.TryRead(Encoding.UTF8.GetBytes(second)));
            editor.Made.ResetWrittenCount();
            TextOut o = new(editor.Made);
            Assert.True(editor.Write(edit, ref o));
            o.Commit();
            return Encoding.UTF8.GetString(editor.Made.WrittenSpan);
        }
    }
}
