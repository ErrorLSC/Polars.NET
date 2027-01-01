using System.Text.RegularExpressions;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Text;

namespace Kaminari.Inazuma.Execution;

/// <summary>What a pattern is asked of a string.</summary>
internal enum PatternUse : byte
{
    /// <summary>Whether it matches.</summary>
    Test,

    /// <summary>How often, as UInt32.</summary>
    Count,

    /// <summary>The first match, or what a group captured of it; null where there is none.</summary>
    First,

    /// <summary>Where the first starts, in characters from 0, as Int64; null where there is none.</summary>
    Place,

    /// <summary>All of them, as a list.</summary>
    All,

    /// <summary>What lies between them, as a list.</summary>
    Between,
}

/// <summary>Strings read by a pattern, those of the rows someone reads alone.</summary>
internal sealed class PatternStep(int target, int input, TextPattern pattern, PatternUse use, int group = 0) : Step
{
    public override bool TakesEntries => use is PatternUse.Test or PatternUse.Count or PatternUse.First or PatternUse.Place;

    private TextPattern Pattern => pattern;

    public override IEnumerable<int> Reads => [input];

    public override int Writes => target;

    public override bool TakesSelection => true;

    public override void Run(Worker worker)
    {
        ref readonly ColumnBlock block = ref worker.Registers[input];
        TextBlocks.PatternWork work = worker.State(this, static (step, _) => new TextBlocks.PatternWork(((PatternStep)step).Pattern));
        worker.Told(work.Memo);
        try
        {
            worker.Registers[target] = Read(block, work, worker);
        }
        catch (RegexMatchTimeoutException)
        {
            throw pattern.TooSlow();
        }
    }

    private ColumnBlock Read(in ColumnBlock block, TextBlocks.PatternWork work, Worker worker) =>
        use switch
        {
            PatternUse.Test => TextBlocks.Matched(block, work, worker.Wanted, worker.Scratch),
            PatternUse.Count => TextBlocks.CountMatches(block, work, worker.Wanted, worker.Scratch),
            PatternUse.First => TextBlocks.Extracted(block, work, group, worker.Wanted, worker.Scratch),
            PatternUse.Place => TextBlocks.PlacesOf(block, work, worker.Wanted, worker.Scratch),
            PatternUse.All => TextBlocks.AllExtracted(block, work.Reader, group, worker.Wanted, worker.Scratch),
            _ => TextBlocks.Split(block, work.Reader, worker.Wanted, worker.Scratch),
        };
}

/// <summary>Strings with <paramref name="most"/> of their matches at most replaced, by a text or (<paramref name="isPlain"/> false) by one that names groups.</summary>
internal sealed class PatternReplaceStep(int target, int input, TextPattern pattern, string replacement, bool isPlain, int most) : Step
{
    public override bool TakesEntries => true;

    private TextPattern Pattern => pattern;

    public override IEnumerable<int> Reads => [input];

    public override int Writes => target;

    public override bool TakesSelection => true;

    public override void Run(Worker worker)
    {
        TextBlocks.PatternWork work = worker.State(this, static (step, _) => new TextBlocks.PatternWork(((PatternReplaceStep)step).Pattern));
        worker.Told(work.Memo);
        try
        {
            worker.Registers[target] = TextBlocks.Replaced(worker.Registers[input], work, replacement, isPlain, most, worker.Wanted, worker.Scratch);
        }
        catch (RegexMatchTimeoutException)
        {
            throw pattern.TooSlow();
        }
    }
}

/// <summary>Whether strings are LIKE a pattern.</summary>
internal sealed class LikeStep(int target, int input, LikePattern pattern) : NestedStep1(target, input)
{
    protected override ColumnBlock Make(in ColumnBlock block, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => TextBlocks.Like(block, pattern, wanted, scratch);
}

/// <summary>The parts of strings between separators, those of the row or one for all, as lists: no more than <paramref name="most"/>, the last with all that is left.</summary>
internal sealed class SplitStep(int target, int texts, int separators, int most = int.MaxValue) : NestedStep2(target, texts, separators)
{
    protected override ColumnBlock Make(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => TextBlocks.Split(first, second, wanted, scratch, most);
}
