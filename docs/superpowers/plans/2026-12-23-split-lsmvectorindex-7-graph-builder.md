# Step 7 of #15592: move the graph build to `VectorGraphBuilder`

**Goal:** the build phases from step 6 leave `LSMVectorIndex` (14,736 lines) for a new package-private `final class VectorGraphBuilder`, about 1,400 lines. No behavior change.

## What moves
- The build phases, `GraphBuildRun` and `BuildValidation`, the progress log and its diagnostics.
- State only the build owns: the build pool, the active build task, the last build cache size and three test hooks.
- The pool shutdown in `releaseBackgroundResources()` becomes one builder method, called at the same point.

## What stays in the index
- `buildGraphFromScratchWithRetry`: `graphBuildLock`, the compaction file lock, removal tracking.
- Every section that takes the index lock, as named methods: start snapshot, live-set publish, empty graph, built graph, on-disk swap, mark mutable.
- These methods receive plain values, never `GraphBuildRun`.
- All writes to `graphIndex`, `ordinalToVectorId`, `graphState`, `graphUnreachableOrdinals`, `persistedGraphSource` and `graphFile`.
- `rewriteDataFileWithLiveEntries` and `publishLocationIndex` (as the design says), and `rebuildSnapshotGeneration`, which searches also read.

## Main risks
- Pool creation must keep locking the index instance, not the builder.
- The build cache is still sized and charged under the JVM-wide sizing lock.
- Logs keep the index as their source; thread names and `getStats()` keys do not change.
- The published graph must not keep the builder's per-build objects reachable.

## Commits, one PR
1. Plan (saved under `docs/superpowers/plans/`), with the unpushed step 6 plan correction already on this branch.
2. Pin tests on the old code: close during a build, pool reuse and resize, failed persist after a compaction, monitor shared with `onSuperseded()`. Each must fail on a deliberate mistake.
3. Encapsulation inside the index: locked sections become methods; tests stop reading `graphBuildPool` and `graphBuildActiveTask` by reflection.
4. The move alone, so `git diff --color-moved` shows it as moved code.

## Checks
- All `index.vector` tests, SQL and Cypher vector tests, `ha-raft` vector classes (one pass), and `census`.
- Every string literal and lock section compared before and after; one independent review.
- Build benchmark old against new, only if the machine is quiet.

## Before the merge
- One nightly run containing step 6 (`8f97e45ef0`) must be clean, checked for graph build time. Work can start before it.
- I ask you before creating the sub-issue, pushing or opening the PR.

## Decided
- Execution: native, approved on 2026-12-23.
