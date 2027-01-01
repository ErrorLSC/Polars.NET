using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Text;

namespace Kaminari.Inazuma.Execution;

/// <summary>What is computed of a register of texts that are JSON: one that is none, among the rows <paramref name="active"/>, fails the query and is named.</summary>
internal abstract unsafe class JsonStep(int target, int source, ActiveRows active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    protected int Source => source;

    protected override int[] Inputs => [source];

    public override bool TakesSelection => true;

    protected override Exception Error(string message) => new InvalidOperationException(message);

    // (What is computed would show the text once more.)
    protected override string Message(Worker worker, int row, ScalarExpr computed) => Failure(worker, row);

    protected override string Failure(Worker worker, int row)
    {
        ReadOnlySpan<byte> text = BlockKernels.Flatten(worker.Registers[source], StorageType.Views, worker.Scratch).Bytes(row);
        return NoJson(text);
    }

    /// <summary>What is said of a text that is none.</summary>
    internal static string NoJson(ReadOnlySpan<byte> text) => $"The text '{Utf8Text.Shown(text)}' is no JSON: {JsonScan.Failure(text)} (json_valid(x) tells which are)";
}

/// <summary>What is <paramref name="asked"/> of the values at <paramref name="path"/>, one of each text.</summary>
internal sealed unsafe class JsonReadStep(int target, int source, JsonPath path, JsonAsked asked, ActiveRows active, ScalarExpr shown) : JsonStep(target, source, active, shown)
{
    public override bool TakesEntries => true;

    protected override ColumnBlock Compute(Worker worker, out ulong* failed) => Compute(worker, worker.Memo(this), out failed);

    private ColumnBlock Compute(Worker worker, MapMemo memo, out ulong* failed) => TextBlocks.JsonRead(worker.Registers[Source], path, asked, worker.Scratch, out failed, memo, worker.Wanted);

    /// <summary>
    /// The steps with those that read the same texts made one, which looks through each text once: it stands where the first of them does, which fails on all rows the others
    /// do. (Between them no step leaves rows out.)
    /// </summary>
    public static IEnumerable<Step> Together(IReadOnlyList<Step> steps)
    {
        HashSet<Step> taken = [];
        for (int i = 0; i < steps.Count; i++)
        {
            if (taken.Contains(steps[i])) continue;
            if (steps[i] is not JsonReadStep first)
            {
                yield return steps[i];
                continue;
            }
            JsonReadStep[] alike = [.. steps.Skip(i).TakeWhile(static s => s is not SelectingStep).OfType<JsonReadStep>().Where(first.ReadsAs)];
            taken.UnionWith(alike);
            yield return alike.Length == 1 ? first : new Several(alike);
        }
    }

    private bool ReadsAs(JsonReadStep other) => other == this || other.Source == Source && !path.IsMany && !other.Path.IsMany && FailsBefore(other);

    private JsonPath Path => path;

    private JsonAsked Asked => asked;

    /// <summary>Several such steps in one.</summary>
    private sealed class Several(JsonReadStep[] steps) : Step
    {
        private readonly JsonPaths _paths = new([.. steps.Select(static s => s.Path)]);
        private readonly JsonAsked[] _asked = [.. steps.Select(static s => s.Asked)];

        public override IEnumerable<int> Reads => steps[0].Reads;

        public override bool TakesSelection => true;

        public override bool TakesEntries => true;

        public override bool MayFail => true;

        public override void Run(Worker worker)
        {
            // (Of a dictionary each has its own entries, made once.)
            if (worker.Registers[steps[0].Source].Encoding != BlockEncoding.Flat)
            {
                foreach (JsonReadStep step in steps) step.Run(worker);
                return;
            }
            TextBlocks.JsonReads reads = worker.State(this, static (step, _) => new TextBlocks.JsonReads(((Several)step)._paths, ((Several)step)._asked));
            Span<ColumnBlock> results = worker.Scratch.Rent<ColumnBlock>(steps.Length);
            reads.Read(worker.Registers[steps[0].Source], worker.Scratch, results, out ulong* failed, worker.Wanted);
            if (failed != null) steps[0].Check(worker, failed);
            for (int i = 0; i < steps.Length; i++) worker.Registers[steps[i].Writes] = results[i];
        }
    }
}

/// <summary>All values at a path that leads to any number of them, as a list of texts; or the names of the object it leads to (<paramref name="names"/>).</summary>
internal sealed unsafe class JsonListStep(int target, int source, JsonPath path, bool names, JsonAsked asked, ActiveRows active, ScalarExpr shown) : JsonStep(target, source, active, shown)
{
    protected override ColumnBlock Compute(Worker worker, out ulong* failed)
    {
        ref readonly ColumnBlock texts = ref worker.Registers[Source];
        return names ? TextBlocks.JsonNames(texts, path, worker.Scratch, out failed, worker.Wanted) : TextBlocks.JsonLists(texts, path, asked, worker.Scratch, out failed, worker.Wanted);
    }
}

/// <summary>Values of any types, each written by its writer, as one JSON text a row.</summary>
internal sealed class JsonMadeStep(int target, int[] inputs, TextBlocks.JsonValueWriter[] writers, JsonGathering making) : Step
{
    public override IEnumerable<int> Reads => inputs;

    public override int Writes => target;

    public override bool TakesSelection => true;

    public override void Run(Worker worker)
    {
        Kept kept = worker.State(this, static () => new Kept());
        worker.Registers[target] = TextBlocks.JsonMade(worker.Gather(inputs), writers, making, worker.Length, worker.Wanted, kept.Memory, worker.Scratch, kept.Room);
    }

    private sealed class Kept : IDisposable
    {
        public TextBlocks.JsonMemory Memory { get; } = new();

        public TextRoom Room { get; } = new();

        public void Dispose()
        {
            Memory.Dispose();
            Room.Dispose();
        }
    }
}

/// <summary>What <paramref name="change"/> makes of a text that is JSON, or of two beside each other; without one whether the second is in the first.</summary>
internal sealed unsafe class JsonChangeStep(int target, int[] sources, JsonEdit? change, JsonPath? path, ActiveRows active, ScalarExpr shown) : CheckedStep(target, active, shown)
{
    protected override int[] Inputs => sources;

    public override bool TakesSelection => true;

    protected override ColumnBlock Compute(Worker worker, out ulong* failed)
    {
        Kept kept = worker.State(this, static (step, _) => new Kept(((JsonChangeStep)step).Path));
        ref readonly ColumnBlock first = ref worker.Registers[sources[0]], second = ref worker.Registers[sources[^1]];
        return change is { } made
            ? TextBlocks.JsonChanged(first, second, sources.Length == 2, made, kept.Editor, worker.Wanted, worker.Scratch, kept.Room, out failed)
            : TextBlocks.JsonContains(first, second, kept.Editor, worker.Wanted, worker.Scratch, out failed);
    }

    private JsonPath? Path => path;

    protected override Exception Error(string message) => new InvalidOperationException(message);

    protected override string Message(Worker worker, int row, ScalarExpr computed) => Failure(worker, row);

    protected override string Failure(Worker worker, int row)
    {
        string failure = "";
        foreach (int source in sources)
        {
            ColumnBlock texts = BlockKernels.Flatten(worker.Registers[source], StorageType.Views, worker.Scratch);
            if (NestedBlocks.IsValid(texts, row) && !JsonScan.IsValid(texts.Bytes(row))) failure = JsonStep.NoJson(texts.Bytes(row));
        }
        return failure;
    }

    private sealed class Kept(JsonPath? path) : IDisposable
    {
        public JsonEditor Editor { get; } = new(path);

        public TextRoom Room { get; } = new();

        public void Dispose()
        {
            Editor.Dispose();
            Room.Dispose();
        }
    }
}

/// <summary>What the value at a path holds, or it and all in it (<paramref name="isTree"/>), as a list of structs.</summary>
internal sealed unsafe class JsonEntriesStep(int target, int source, string path, bool isTree, ActiveRows active, ScalarExpr shown) : JsonStep(target, source, active, shown)
{
    private readonly JsonPath _path = JsonPath.Parse(path);

    protected override ColumnBlock Compute(Worker worker, out ulong* failed) =>
        TextBlocks.JsonEntries(worker.Registers[Source], path, _path, isTree, worker.State(this, static () => new TextBlocks.JsonEntriesMemory()), worker.Wanted, worker.Scratch, out failed);
}
