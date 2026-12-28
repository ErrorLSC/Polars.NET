"""The times of `run.sh click` side by side: click_vs.py <engine's output> <duck's> <polars'> [an older output of the engine's]. Sorted by what is lost to the faster of the others."""
import math, re, sys


def engine(path):
    return {m[1]: float(m[2]) for line in open(path) if (m := re.match(r"(q\d+).*T\d+ +([\d.]+) ms   \(planned", line))}


def other(path):
    return {p[0]: float(p[2]) for line in open(path) if len(p := line.split()) == 3 and p[1] != "failed"}


ours, duck, polars = engine(sys.argv[1]), other(sys.argv[2]), other(sys.argv[3])
old = engine(sys.argv[4]) if len(sys.argv) > 4 else {}
rows = [(q, ours[q], duck.get(q), polars.get(q), old.get(q)) for q in ours]
for name, at in (("duckdb", 2), ("polars", 3), ("before", 4)):
    both = [r for r in rows if r[at]]
    if both:
        print(f"{name}: {len(both)} queries, ours {sum(r[1] for r in both):.0f} ms, theirs {sum(r[at] for r in both):.0f}; geometric mean ours / theirs {math.exp(sum(math.log(r[1] / r[at]) for r in both) / len(both)):.2f}, faster on {sum(r[1] < r[at] for r in both)}")
show = lambda v: f"{v:10.1f}" if v else "         -"
for r in sorted(rows, key=lambda r: min(x for x in (r[2], r[3], 1e9) if x) - r[1]):
    best = min(x for x in (r[2], r[3], 1e9) if x)
    print(f"{r[0]} {show(r[1])} duckdb{show(r[2])} polars{show(r[3])}  x{r[1] / best:.2f}" + (f"  before{show(r[4])}" if old else ""))
