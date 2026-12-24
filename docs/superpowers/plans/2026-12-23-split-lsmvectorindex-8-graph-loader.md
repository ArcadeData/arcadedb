# Step 8 of #15592: move the load and reuse of a persisted graph to `VectorGraphLoader`

**Goal:** the code that decides whether a graph on disk can be used leaves `LSMVectorIndex` (13,080 lines) for a new package-private `final class VectorGraphLoader`, about 1,000 lines. No behavior change.

## What moves
- The load, reuse or rebuild decision, including reuse after deletions.
- The unlocked half of the prefix reuse: finding the gap, reading its vectors, checking the PQ codes.
- The two ordinal-walk test hooks, the only state this code owns.

## What stays in the index
- `graphBuildLock`, the "still to be decided" latch, and starting a build after the lock is released.
- Every write to the graph, as three write-locked methods: after the walk, through the ordinal map, as a prefix. They look alike but differ in state, mutation count and checks, so I don't merge them.
- `discoverAndLoadGraphFile`, `getOrCreateGraphFile` (they set `graphFile`) and `findUnreachableOrdinals` (the load doesn't use it).

## Main risks
- The check for ids removed during the walk, and the pairing of PQ codes with the graph, must stay in the same locked section as the publish.
- An exception while publishing after the walk must still end in a rebuild.
- The latch is cleared only after a prefix is published; otherwise a second search starts a full rebuild.
- Vectors are read before the publish, never under the index lock.

## Commits, one PR
1. This plan, under `docs/superpowers/plans/`.
2. Pin tests on the old code: one deliberate mistake per risk, and a new test only where the current suite misses it.
3. Encapsulation inside the index; `ProductQuantizationTest` stops calling the decision by reflection.
4. The move alone, so `git diff --color-moved` shows it as moved code.

## Checks
- Vector tests of `engine` (SQL, Cypher, slow lanes) in three JVMs, `ha-raft` vector classes, `census`.
- String literals and locked sections compared before and after; one independent review. No benchmark: the design asks for none here.

## Order
- Step 8 merges only after a clean nightly that contains step 7.
- I ask before creating the sub-issue, pushing or opening the PR.

## Decided
- Execution: native, approved on 2026-12-23. Work starts on top of the step 7 branch and moves onto `main` once #15878 is merged.
