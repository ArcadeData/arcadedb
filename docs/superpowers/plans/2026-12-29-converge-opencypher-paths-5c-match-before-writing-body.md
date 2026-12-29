# Converge the openCypher paths, step 5c: MATCH before a body that writes, and several MERGE

**Goal:** a run of `MATCH` clauses before a body that writes, and a statement with several `MERGE`, are planned by the optimizer: same rows, and no slower. Last part of item 7 (Tier 3) of `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`. Base: `main` with #16268.

| Shape | Example | Route today |
|---|---|---|
| Before a `CALL { }` that writes | `MATCH (a:A) CALL (a) { CREATE (:B {id: a.id}) } RETURN a` | `WRITES_IN_A_BODY` |
| Before a `FOREACH` | `MATCH (a:A)-[:R]->(b) FOREACH (x IN [b] \| SET x.y = 1)` | the same |
| With a user-defined function | `UNWIND $ids AS k MATCH (n:A {id: k}) SET n.x = my.own(k)` | the same |
| Several `MERGE`, or a `MERGE` and a `DELETE` | `MATCH (a:A) MERGE (n:N {id: a.id}) MERGE (a)-[:S]->(n)` | `SEVERAL_MERGES_OR_MERGE_WITH_DELETE` |

## What changed since the plan of 5b
That plan said the steps answer these shapes by batches of 100 rows, so that what is right had to be decided first. The measurements below do not show it. The read/write barriers of the step builder already weigh what a `CALL { }` or a `FOREACH` writes, and a planned run gets the same barriers. So the rule stays the one of 5b: a clause runs for every row before the next one starts, and nothing new has to be decided.

## What was measured
A prototype that only opens the two gates, against `main`:

- **Rows and graph:** 1,128 statements (12 kinds of `MATCH`, 21 kinds of write, in a `CALL { }`, in a `FOREACH` and at the top level) with 5 and with 250 nodes, and 768 more with several `MERGE`, `MERGE` with `DELETE`, and `CALL { } IN TRANSACTIONS OF 10 ROWS` with 120 nodes. No difference.
- **Tests:** TCK 3,897, 0 failed. In about 25,000 openCypher and related tests, 8 failures check the old route and are to be updated. The other 3 are not from the change: 1 needs the module folder, 2 pass when run alone.
- **One wrong answer:** a user-defined function that writes, between two `MATCH`. `UNWIND range(1, 250) AS k MATCH (a:A {id: k}) WITH a, my.up(a.id + 1) AS z MATCH (b:A) WHERE b.x = a.id RETURN count(*)` answers 150, where the steps answer 1, which is right.

Time, median of 4 alternating pairs, 2,000 nodes of each type:

| Shape | No view | With a view |
|---|---|---|
| Two clauses, the last one selective, then a body | 51.9 → 0.33 ms | 43.6 → 0.21 ms |
| Pattern found by its far end, then a body | -22% | -23% |
| One node by index, then a body | -17% | -22% |
| Two `MERGE`, node by index | -6% | -9% |
| One hop, then `FOREACH ... SET` | -6% | **+12%** |
| 1,000 rows by index, then two `MERGE` | **+7%** | -3% |
| The other 7 shapes | -1% to +4% | -17% to +3% |

The two in bold are measured again first: fixed if they are real, or listed in the PR.

## The change
1. **Gate.** `writesInABody` and `WRITES_IN_A_BODY` go away. `SEVERAL_MERGES_OR_MERGE_WITH_DELETE` stays only as a reason to plan the statement by its runs, as `CALL_OR_FOREACH` does.
2. **User-defined functions.** A run before a clause that calls one is planned. One that calls it, or comes after it, keeps the steps (changed after the review: a plan may call the function once for all the rows, and a barrier in front of the run makes a bulk load hold every row, and fail past 1,048,576 of them).
3. **Comments** that explain the old gate, and the reasons they give, are corrected.

## Main risks
- **A Graph Analytical View** read by a run while a body after it writes. The grid above had no view, so it runs again with one before anything else.
- **`IN TRANSACTIONS` after the run.** Each batch commits while the scan of the run is open. Rows agree in the grid; the tests add updates that move a node in the index the run reads.
- **Memory.** A bulk load that streams today must keep streaming, `UNWIND ... MATCH ... CALL { } IN TRANSACTIONS` above all.
- **An optimizer failure** on these runs now reaches the user, as for every moved shape.

## Left as it is
- A run after a `CALL { } IN TRANSACTIONS` that writes keeps the steps (`MATCH_AFTER_COMMITTED_BATCHES`).
- A user-defined function that writes what an open `MATCH` before it still reads: `MATCH (a:A) MATCH (b:B {id: a.id}) WITH a, my.mk(a.id + 1) AS z RETURN count(*)` answers 252 instead of 250 on `main`, on the optimizer already. A barrier there would make every statement that calls a user-defined function hold all its rows.
- `MATCH (a:A) WHERE a.x > 0 CALL (a) { MATCH (o:A {id: a.id + 1}) DETACH DELETE o }` on an indexed `x` leaves another graph than when every row is read first, on both paths. It is looked at in step 2, and gets an issue of its own if it is a bug.

## Commits, one PR
1. This plan.
2. Tests on today's code, on both paths: the grid as a parameterized test with 1, 100, 101 and 250 rows, with and without a view, user-defined functions that write, and the benchmark.
3. The gate and the functions.
4. Design doc: "Done in step 5c".

## Checks
- All engine test classes, TCK, `census`, `integration`, Gremlin, GraphQL and Bolt, on the final commit.
- **Shadow census** and **random statements** with these shapes: rows and graph compared on both paths.
- **Benchmark** before and after, 4 alternating pairs. A shape more than 5% slower is fixed, or listed in the PR.
- **Each part undone once** to prove that a test catches it, then one independent review before the PR is opened. The merge waits for CI and for CodeRabbit.

## After this, in Tier 3
- 5d: a `WHERE` inside a node and dynamic labels, with the small leftovers.
- 5e: quantified path patterns.
- 5f: `shortestPath` and `allShortestPaths`.
