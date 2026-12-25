---
name: step
description: One step of the managed engine's (Inazuma) approved plan, from reading its report to the push - code, random plans, timing, review, regression, commits, memory. Use when the user types /step or asks for the next Inazuma step.
argument-hint: "[step number or topic; default: the next one in memory]"
---

# One step of the engine

The step: $ARGUMENTS (none given: the one the Inazuma design note in memory calls next). Do one step, then stop.

1. **Read.** The design note in memory (scope, decisions, traps), the reports it names for this step, the READMEs of
   `kernel/Inazuma` and of the Sazanami folders touched, then the code. The design is approved: do not reopen it. If the
   step has no approved design, show the plan and wait for the go.
2. **Write.** Look in Sazanami before writing a kernel, a queue or a helper. What the step leaves out is refused by name.
3. **Test.** In `tests/Inazuma.Tests`: extend the random plans against the row model (`PlanTests.Grow`) to reach the new
   code, then run 20000 rounds once: `${CLAUDE_SKILL_DIR}/rounds.sh` (8 shards side by side, minutes; the test itself keeps its thousand).
   A shard that gets no result hung: find the round before going on. Add direct tests for what random plans cannot reach
   (failures, limits, extremes). New blocking entry points get a case in `Polars.Config.Tests/StarvedPoolTests`. Every
   run under the limits of `AGENTS.md`.
4. **Time.** `${CLAUDE_SKILL_DIR}/measure/run.sh` (without arguments: its usage): `data` once, `build` after every
   change, `time`, `prof`. Add cases for the step to `Program.cs`, and to `polars_bench.py` for the comparison with
   Python Polars. Look at the profile before guessing. All open questions in one screening round; defaults from broad
   plateaus.
   Check 1 thread and all threads: a gain in one can cost the other. Then `aot`, and `AOT=1` on `time`: what the JIT
   makes up for by profiling (bounds checks, inlining) Native AOT does not.
5. **READMEs**: structure and rules only, no progress and no numbers of the day.
6. **Review.** Running this skill is the user's request for this workflow: two reviewers with different topics over the
   uncommitted diff, each finding then checked by a verifier who tries to refute it. Tell them what the tests cover and
   what is known and accepted; they edit nothing. Fix what is real, with a test for each.
7. **Regression.** The groups the change touches, as `AGENTS.md` says (it outranks this list): for a change of the engine's
   or Sazanami's code `scripts/regress.sh inazuma conformance aot sazanami files lakehouse`, plus `config-starved-1..4`
   when threads or blocking calls changed, plus `linq fsharp tpc` when the query compiler did. No Spark without
   evidence. Report failures and what the durations list; rerun alone what is listed as slower.
8. **Commit** by topic (Sazanami apart from Inazuma) and push, only if the user allowed it in this session; else say
   what is ready.
9. **Memory.** In the design note: the step done (commits, what differs from the design and why, numbers, traps, what is
   left), and the next step with what to read for it. Then stop and report: what was built, the numbers against Python
   Polars, what the review found, what is left.
