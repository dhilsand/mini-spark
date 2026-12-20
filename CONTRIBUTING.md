# Contributing to mini-spark

Thanks for your interest in contributing! `mini-spark` is built as a small, readable way to learn how Apache Spark's core works under the hood.

## Philosophy

1. **Clarity over completeness.** Keep the codebase compact (< 2,500 LOC) and easy to read in an afternoon.
2. **Minimal dependencies.** Every new library adds surface area and hides mechanics that are better seen directly (right now the only runtime dependency is Netty).
3. **Explain the *why*.** Prefer short, opinionated comments explaining design trade-offs over restating what the code does.
4. **Stay honest about simplifications.** When taking a localhost or educational shortcut, name it in the code and in `README.md`.

## Development setup

Prerequisites:
- **Java 17+**
- **sbt** (project uses `1.10.11` via `project/build.properties`)

Common commands:

```bash
sbt compile                               # Compile main sources
sbt test                                  # Run unit & large-scale shuffle tests
sbt assembly                              # Build fat jar for multi-JVM runs
./run.sh wordcount                        # End-to-end multi-JVM shuffle demo
./run.sh bigshuffle --n 10000 --slices 4  # Self-verifying multi-JVM shuffle smoke test
sbt "runMain minispark.scratch.Scratch"   # Run local RDD playground without a cluster
```

## Good contribution ideas

- **Network shuffle block fetch** — replace local disk reads in `ShuffleStore.readReduceSlice` with a Netty block-fetch RPC using `MapOutputTracker` locations.
- **Task retries & executor failure handling** — track in-flight tasks in `TaskScheduler`, detect dead executors via `Heartbeat`, and re-queue lost tasks (and map outputs).
- **Map-side combiners** — pre-aggregate values per key before writing shuffle blocks in `reduceByKey`.
- **Caching / persistence** — add `cache()` / `persist()` on `RDD` so reused lineages avoid recomputation.
- **Narrow transformations** — implement `coalesce()` or `UnionRDD` (using the existing `RangeDependency` seam).
- **Docs & diagrams** — tighten explanations, add Mermaid diagrams, or improve learning exercises.

## Pull request guidelines

- Keep PRs small and focused on one idea or fix.
- Add or update tests in `src/test/scala/minispark/` for behavioral changes.
- Update `README.md` or `docs/ARCHITECTURE.md` if you add or change core abstractions.
- Run `sbt test` and at least one `./run.sh` smoke test before opening your PR.
