# Split `LSMVectorIndex`: design

Date: 2026-12-17
Status: approved by the maintainer on 2026-12-18
Issue: #15592 (phase 3 of #15594). Parent design: `2026-12-15-engine-architecture-phases-design.md`
Scope: package `com.arcadedb.index.vector` of the `engine` module, and its tests

Figures are for `main` at `d99731d7f4`. They come from a script that matches names in the source, not from a compiler, so read
them as approximate. Use the method names; line numbers will drift.

## Why

Same purpose as the parent design: **fewer regressions**. A fix to product quantization should not need a review of the rebuild
scheduling, and a reviewer should be able to tell which state a change can reach.

Today the class has 17,941 lines, about 490 methods and 100 instance fields. 60 commits touched it in the last month, most of them
fixes. `buildGraphFromScratchExclusively` alone has 1,356 lines.

## What the code looks like

Methods grouped by responsibility, with their comments. "Own state" counts the fields that no other group touches.

| Group | Lines | Own state | What ties it to the rest |
|---|---|---|---|
| Search (walks, exact scans, grouped, approximate) | 4,000 | 6 of 18 fields | Reads the graph and its ordinal map; can start a load or a build |
| Full graph build | 2,200 | 6 of 40 | Writes almost all the shared state |
| Rebuild scheduling, thresholds, heap admission | 2,050 | 13 of 40 | One method writes the graph (`admitByDemotingResidentGraph`) |
| Data pages, locations, ids | 2,000 | 3 of 26 | Used by every group |
| Write path, replay, undo, `build` | 1,550 | 3 of 22 | Holds the index write lock |
| Load and reuse of a persisted graph | 1,350 | 2 of 21 | Same shared writes as the build |
| Search caches, searcher pool, heap shares | 700 | 4 of 15 | The build and `drop` replace the caches |
| Product quantization (PQ) | 650 | 2 of 7 | Two methods outside it write `pqCodes` |
| Delta buffer | 250 | 1 of 7 | Eight groups use the list directly |
| INT8 and BINARY conversion | 150 | none | Reads only the metadata |

The hard part is a small core that almost every group uses: `graphIndex`, `ordinalToVectorId`, `graphState` and
`graphUnreachableOrdinals`. They are separate volatile fields, published together under the index write lock. Five methods write
the graph, in the build, load and demotion code.

## Goals

- Each extracted class owns its state. No other class writes that state except through its methods.
- The graph core, the locks and the lock order stay in `LSMVectorIndex`.
- Each PR can be reviewed as moved code plus a short list of changed lines.
- `LSMVectorIndex` ends at roughly 7,000 lines: lifecycle, write path, replication, pages and locations, locks, graph core.

## Non-goals

- No change to behavior, file formats, the replication protocol, settings, metrics, statistics or public API.
- No change to locking, and no merge of the four graph fields into one object. That may be worth doing later, as its own issue.
- No performance work and no bug fixes. A bug found on the way gets its own issue.
- Data pages, locations and the write path are not extracted. Reassess them when this is done.

## What would make this a failure

- Helper classes that still reach into the fields of the index. The file gets shorter and the coupling stays.
- A PR that moves code and changes it, so a regression cannot be attributed.
- A slower search or commit.

## Approaches considered

| Approach | Trade-off |
|---|---|
| **1. Classes that own their state, graph core stays in the index (recommended)** | Removes the coupling one group at a time. Needs some state encapsulated before the big moves |
| 2. Helper classes that use the fields of the index | Fastest, almost pure moves. Every class can still change everything, so it doesn't serve the purpose |
| 3. One shared state object, with all logic outside the index | Cleanest end state. Touches every lock site at once, which is the highest risk in this class |

## How the classes fit together

- An extracted class gets a reference to its `LSMVectorIndex`, as `VectorIndexReplayUndo` does today. No interface is added: there
  is only one implementation.
- It calls package-private **methods** of the index, never its fields. Each PR lists the methods it had to open.
- It never takes the index lock or `graphBuildLock` itself. Code that needs a lock calls a method of the index that takes it, or
  states that the caller holds it. Where the code asserts that today (the delta buffer), the assertion stays.
- Writes to the graph core stay in the index, as named methods that keep today's order of writes inside one write-locked section.
- The caller still reads the graph and its ordinal map once and passes both on. No class reads them a second time in one search.

### Lock order to preserve

1. Rebuild permit, then `graphBuildLock`, then the index lock. Never ask for a permit while holding `graphBuildLock`.
2. A search takes the database read lock, then the index read lock.
3. The lock for the dimensions decision comes before the index write lock.
4. Locations are loaded before the index write lock or `graphBuildLock` is taken, not under them.

The instance monitor (`synchronized` methods) guards the start of async rebuilds, the inactivity task, the creation of the build
pool and `onSuperseded`. These must keep sharing **one** monitor, so the moved code locks the index instance, not itself.

### Easy to break without noticing

- **Log category.** The logger is named after the class of the object passed to `log(...)`, and 229 calls pass the index. Moved
  code passes the index, not `this`; otherwise log filters stop matching.
- **Thread names** and the keys returned by `getStats()` stay the same.
- **Reflection in tests.** The vector tests look up about 17 private members by name. Each PR moves those lookups to package-private
  accessors before it moves the member, so a missed one fails to compile.

## Steps

One PR each, in this order. Class names are proposals.

| # | PR | New class | Approx. lines | Risk |
|---|---|---|---|---|
| 1 | Quantization: PQ, INT8, BINARY | `VectorProductQuantization`, `VectorQuantizer` | 800 | low |
| 2 | Search caches, searcher pool, heap shares | `VectorSearchCaches` | 700 | low |
| 3 | Delta buffer: list, payload count, budget | `VectorDeltaBuffer` | 250 | medium, on the commit path |
| 4 | Rebuild policy: thresholds, scan budget, heap admission | `VectorRebuildPolicy` | 1,000 | low |
| 5 | Rebuild scheduling: async, search-started and inactivity builds, permits | `VectorRebuildScheduler` | 1,000 | high, threads and lock order |
| 6 | Split the 1,356-line build method into phases, inside the index | none | 1,350 changed in place | high |
| 7 | Move the graph build | `VectorGraphBuilder` | 2,200 | medium, after 6 |
| 8 | Move the load and reuse of a persisted graph | `VectorGraphLoader` | 1,350 | medium |
| 9 | Exact scans, delta scans and grouped search | `VectorExactScan`, `VectorGroupedSearch` | 2,000 | medium, on the query path |
| 10 | Plain and approximate search | `VectorSearch` | 2,000 | medium, on the query path |

### Why this differs from the issue

The issue expects rebuild scheduling, graph building, quantization, delta buffer, search. The changes:

- **Quantization first.** It has the fewest ties to the rest: no lock, and two outside writers. It tests the pattern at the lowest risk.
- **Caches added.** The build, the rebuild policy and the search all depend on them, so they come before all three.
- **Delta buffer before the build.** The build, the load and the search all change or read the list directly. Closing it first makes
  each later step smaller.
- **Scheduling in two parts.** The calculations can be tested without threads. The thread code then moves alone.
- **Building in two parts.** Splitting the long method and moving it in one PR would be unreviewable.

### Notes per step

1. `renumberResidentIds` and `materializeLocations` write `pqCodes` today. They call the new class instead. `pqCodes` stays one
   reference, so codes are never paired with another build's codebook or ordinal map.
2. The lock for cache sizing is JVM-wide (`SEARCH_CACHE_SIZING_LOCK`) and stays static.
3. The list is an `ArrayList` in a volatile field, changed in place under the write lock and replaced by the build and the
   renumbering. Both behaviors stay. Queuing a vector must not allocate more than today.
4. `admitByDemotingResidentGraph` decides and also drops the graph. The decision moves; the drop stays in the index.
5. `REBUILD_SEMAPHORE` and the budget for small builds stay static and JVM-wide. `graphBuildLock` and its condition stay in the
   index. `releaseBackgroundResources()` keeps its order: timer, ledger, pool, async thread, search thread.
6. Proposed phases: read the live set from the pages; cross-check it against records and locations; rewrite the data file for a
   compaction; validate and preload; build; publish; persist. Values now held in local variables go in one per-build object.
7. `rewriteDataFileWithLiveEntries` and `publishLocationIndex` stay in the index, with the pages.
8. The check that decides between loading, reusing and rebuilding stays under `graphBuildLock`, and the build still starts after it
   is released.
9. and 10. `underSearchLocks` stays in the index. Scorers and filters keep their types, so the hot loops don't gain a virtual call.

## Each PR

- Starts with tests that pin the current behavior of the group where coverage is missing. They pass on the old code first.
- Has the encapsulation and the move in separate commits, so `git diff --color-moved` shows the second as moved code.
- Keeps method names and comments, so a fix made on the old file is easy to apply to the new one.
- Runs all vector tests, including the `vector` and `slow` lanes, the vector classes of `ha-raft`, and the `census` module.
- For steps 2, 3, 9 and 10, compares search and insert benchmarks before and after on the same machine.
- Waits for one nightly performance run after the merge before the next PR merges.

## Risks

| Risk | Answer |
|---|---|
| Conflicts with fixes: about two commits a day touch this file | Short-lived PRs, and no automated issue run on vector issues while one is open |
| Lock order broken by a move | Locks stay in the index. Step 5 also tests a search that waits for a permit while an async rebuild runs |
| Slower hot path | No new allocation, no new interface on the path, benchmarks as above |
| The parked work on delta segments (PR #14312) no longer applies | Accepted: it would need to be redone on the new classes, mainly after steps 3, 7, 9 and 10. #14414 asks for its extraction and depends on the same decision |

## Decisions

Approved by the maintainer on 2026-12-18, with the proposals as written:

1. **Scope:** steps 1 to 5 in 27.1.1, steps 6 to 10 in the next release. The index is complete and shippable after every step.
2. **Order:** the order of this document, in place of the one in the issue.
3. **Sub-issues:** one per step under #15592, opened when the step starts.

## Left to the builder

Final class names, the exact split of methods between steps 4 and 5 and between 9 and 10, and which pin tests are missing.
