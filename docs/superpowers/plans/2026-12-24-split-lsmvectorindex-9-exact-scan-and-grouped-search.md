# Step 9 of #15592: move the exact scans and the grouped search out of `LSMVectorIndex`

**Goal:** the code that scores vectors without walking the graph, and the grouped search, leave `LSMVectorIndex` (12,293 lines) for three new package-private `final` classes, about 1,850 lines in all. No behavior change.

## What moves
- **`VectorScorers`** (about 300 lines): how a search scores a candidate. The exact, PQ and BINARY scorers and the score function of the graph walk.
- **`VectorExactScan`** (about 700 lines): the delta buffer scans, the brute-force scans, the scans of a read-only database without a graph, and the pre-filter plan with its answers.
- **`VectorGroupedSearch`** (about 900 lines): the grouped search, its BINARY rerank, the group cap and its per-query state.

The design names two classes. The scorers get a third because the scans, the grouped search and step 10 all use them.

## What stays in the index
- The public search methods, with their signatures and Javadoc. The grouped ones become one call.
- `underSearchLocks`, the check for retired files, and `publishScanWithoutGraph`, which writes the ordinal map.
- What the plain search shares and step 10 will move: `allowListShare`, `walkFilter`, `searchBeam`, the plain and PQ walks.
- The ranked-record helpers (`scoredNeighbor`, `followRankedRecord`), part of the public API.

## Main risks
- **One snapshot per search.** The graph, its ordinal map, the PQ codes with their codebook, and the delta list are read once and passed on. A second read could pair an ordinal with another build's vector (#4581, #10786).
- **Order of the group cap.** It is first come, first served, so delta rows and graph rows must stay merged by distance.
- **Speed.** These are per-vector loops: no new allocation, interface or call inside them. The values read before a loop today are still read before it.
- **A stopped walk** must still discard its searcher instead of returning it to the pool.
- **Statistics and logs:** the scan work that triggers rebuilds, the search counters, and the index as the source of every log line.

## Commits, one PR
1. This plan.
2. Pin tests on the old code: one deliberate mistake per risk, and a new test only where the current suite misses it.
3. Encapsulation inside the index. Three tests stop calling private methods by reflection (`LSMVectorIndexBruteForceScanTest`, `VectorPrefilterTest`, `ProductQuantizationTest`).
4. The move alone, so `git diff --color-moved` shows it as moved code.

## Checks
- Vector tests of `engine` (SQL, Cypher, slow lanes) in three JVMs, `ha-raft` vector classes, `census`.
- Benchmarks before and after on this machine, alternating and with nothing else running: `VectorSearchLatencyBenchmark`, and `VectorPrefilterBenchmark`, which covers the plain, PQ and grouped searches. A slowdown beyond the spread of the "before" runs stops the PR.
- String literals compared before and after; one independent review.

## Order
- Step 9 merges only after a clean nightly that contains step 8 (`76f9e20563`), checked for search latency too.
- I ask before creating the sub-issue, pushing or opening the PR.

## Execution
Native, as for step 8: I write it in this session and one fresh reviewer checks the whole branch.
