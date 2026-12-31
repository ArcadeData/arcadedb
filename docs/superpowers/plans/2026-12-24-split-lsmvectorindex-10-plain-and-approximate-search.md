# Step 10 of #15592: move the plain and approximate search out of `LSMVectorIndex`

**Goal:** the last search code leaves `LSMVectorIndex` (10,401 lines) for one new package-private `final` class, `VectorSearch`, of about 1,000 lines. No behavior change. This is the last step of #15592.

## What moves
- **The two searches:** the exact one (`searchNeighbors`) and the body of the PQ one (`findNeighborsFromVectorApproximate`).
- **The BINARY search:** the walk on one-bit codes and the rerank on the stored vectors.
- **The graph walk:** the beam size, the walk filter, both walks with their pooled searcher, and the choice of fused PQ codes.
- **Completing a short answer:** the budget of rows a full answer holds, the counts behind it, and its log line.
- **`allowListShare` and `walkFilter`**, which `VectorGroupedSearch` then calls on `VectorSearch`.

## What stays in the index
- The public search methods, with their signatures, Javadoc, validity check and choice of quantization. Each becomes a call.
- `get(keys, limit)`, part of the index API.
- `underSearchLocks` and the check for retired files.
- `transactionOverlay`, `mergedDelta` and the ranked-record helpers, which the scans, the commit path or the public API also use.

## Main risks
- **One snapshot per search.** The graph, its ordinal map and the PQ codes must belong together, or a vector is scored as another one (#4581, #10786). The exact search reads the graph field several times under the read lock. It will read it once and pass it on, as the design asks; the lock already makes those reads equal.
- **`k` is computed twice on purpose:** before the lock as a bound, under it as the real value (#13262).
- **PQ falling back to exact** happens after the lock is released, since the exact search can take the write lock. It must count as one search in the statistics.
- **A stopped walk** must still discard its searcher instead of returning it to the pool.
- **Speed:** no new allocation, interface or call inside the per-vector loops.
- **Logs:** the index stays the source of every log line.

## Commits, one PR
1. This plan.
2. Pin tests on the old code: one deliberate mistake per risk, and a new test in `VectorSearchPlansTest` only where the current suite misses it.
3. Encapsulation inside the index. `VectorPrefilterTest` and `VectorExhaustiveSearchTest` call two helpers directly and follow them to the new class in commit 4.
4. The move alone, so `git diff --color-moved` shows it as moved code.

## Checks
- Vector tests of `engine` (SQL, Cypher, slow lanes) in three JVMs, `ha-raft` vector classes, `census`.
- Local benchmarks before and after, alternating and with nothing else running: `VectorSearchLatencyBenchmark`, `VectorPrefilterBenchmark` and `BinarySearchBenchmark`.
- The vector workload on `perf-01`, base and branch alternating, at least two runs each, before the merge. A slowdown beyond the spread of the base runs stops the PR.
- String literals compared before and after; one independent review.

## After this step
- `LSMVectorIndex` ends at about 9,400 lines, not the roughly 7,000 the design hoped for. What is left is what the design kept there: the write path, replication, pages and locations, locks and the graph core.
- The design says to reassess extracting the pages, locations and write path at this point. That would be a new issue, not part of this step.
- #15592 can then be closed.

## Order
- Step 10 merges only after a clean nightly that contains step 9 (`1e12109754`).
- I ask before creating the sub-issue, pushing, opening the PR or starting runs on `perf-01`.

## Execution
Native, as for step 9: I write it in this session and one fresh reviewer checks the whole branch.
