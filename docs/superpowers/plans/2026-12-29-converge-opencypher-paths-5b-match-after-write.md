# Converge the openCypher paths, step 5b: MATCH after a write

**Goal:** a run of `MATCH` clauses after a write is planned by the optimizer: same rows, and no slower. Second part of item 7 (Tier 3) of `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`. Base: `main` with the fix of `fix/16221-bare-call-columns`.

| Shape | Example | Today |
|---|---|---|
| After `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE` | `UNWIND $rows AS r MERGE (n:N {id: r.id}) WITH n, r MATCH (b:B {id: r.b}) MERGE (n)-[:K]->(b)` | the later `MATCH` is on the steps (`MATCH_AFTER_WRITE`, 529 runs in the census) |
| After a `FOREACH` | `FOREACH (i IN $ids \| CREATE (:N {id: i})) WITH 1 AS one MATCH (n:N) RETURN count(n)` | the same |
| After a procedure or a subquery that writes | `MATCH (a:A) CALL (a) { SET a.v = 2 } MATCH (a)-[:R]->(b) RETURN b` | the same |

## Only the first half of what was called 5b
The other half is a `MATCH` *before* a body that writes (`WRITES_IN_A_BODY`, 726 runs), as in `MATCH (a) CALL (a) { CREATE (:B) } RETURN a`, and a statement with several `MERGE`. There the steps answer by batches of 100 rows, so what is right has to be decided first. It gets a plan of its own, step 5c.

## The rule
Cypher runs a clause for every row before the next one starts, so a `MATCH` sees all that the clauses before it wrote. `CypherEagernessAnalyzer` already tells when a write can change what a `MATCH` reads, and the steps then read all the rows first (`EagerStep`). When it cannot, the order makes no difference and the rows stream.

A planned run keeps that rule, with four additions. Each comes from wrong rows of a prototype that only opened the gate (36 failed tests, one of them in the TCK):

1. **One barrier for the whole run.** The analyzer is asked for every clause of the run, and the barrier stands before the first one. Today it is asked clause by clause, which would put a barrier inside the run.
2. **The input comes first.** The run reads its first input row before any operator opens a scan. A join opens its other side first otherwise, before the write ran: `CREATE (:B) WITH 1 AS one MATCH (b:B)` found nothing.
3. **The names a `CREATE` or a `MERGE` binds** count as bound: nodes, relationships and paths. `MatchSegment` leaves them out today.
4. **No graph view** in a run after a write. A view holds the graph from before the statement.

A second prototype with the four has 14 failed tests, none in the TCK. 13 of them check the old route or the old list of runs. The last one is a `MATCH` after `CALL { } IN TRANSACTIONS`, which reads a value from before the last commit. It is fixed, or that shape stays on the steps under a route of its own.

## What was measured
2,000 nodes of each type and 16,000 relationships, median of 3 alternating runs, with the second prototype, no view.

| Shape | Before | After |
|---|---|---|
| `SET`, then two clauses, the last one selective | 49.0 ms | 0.03 ms |
| `FOREACH`, then a pattern found by its far end | 0.015 ms | 0.012 ms (-20%) |
| `SET`, then a pattern found by its far end | 0.017 ms | 0.014 ms (-18%) |
| `SET`, then one hop | 2.03 ms | 1.75 ms (-14%) |
| `CREATE`, then one `MATCH` by index | 0.025 ms | 0.023 ms (-8%) |
| A body that writes, then a hop | 1.52 ms | 1.46 ms (-4%) |
| Bulk load of 1,000 rows, `MERGE` or `CREATE` | 13.0 / 12.7 ms | 12.6 / 12.3 ms (-3%) |

Shapes where the steps read a view after a write are not measured yet, and are the first thing the benchmark adds.

## Main risks
- **A type the statement itself creates.** The plan is made before the write runs. `CREATE (:A:D) WITH 1 AS x MATCH (n:A:D)` was planned to no row, as no type carried both labels. The second prototype answers it; the tests cover a new label, a new relationship type and a new pair of labels.
- **A write the analyzer does not see**, in a procedure, a function or a body. It counts as writing everything.
- **Memory.** A barrier holds the rows of its input, charged to the heap budget. A bulk load must keep streaming wherever it streams today.
- **A deleted node on the row** that the later `MATCH` uses. Same answer, or same error, as on the steps.
- **An optimizer failure** on these runs now reaches the user, as for every moved shape.

## Commits, one PR
1. This plan.
2. Tests on today's code, on both paths: every write in front of every kind of run (bound node, free node, `OPTIONAL MATCH`, path, several clauses), with 1, 100, 101 and 250 rows, and the benchmark.
3. The four additions and the gate. The route `MATCH_AFTER_WRITE` goes away, or keeps only the shape after `IN TRANSACTIONS`.
4. Design doc: "Done in step 5b".

## Checks
- **All** engine test classes. The list used up to step 5a held 1,244 of 2,777, which is why two CI failures of #16223 were missed. Classes that need the module folder run with Maven.
- TCK, `census`, `integration`, Gremlin, GraphQL and Bolt, on the final commit.
- **Shadow census** and **random statements** with writes before a `MATCH`: the rows and the graph left behind are compared on both paths.
- **Benchmark** before and after, 4 alternating pairs. A shape more than 5% slower is fixed, or listed in the PR.
- **Each part undone once** to prove that a test catches it, then one independent review **before** the PR is opened. The merge waits for CI and for CodeRabbit.

## After this, in Tier 3
- 5c: a `MATCH` before a body that writes, and several `MERGE`.
- 5d: a `WHERE` inside a node and dynamic labels, with the small leftovers.
- 5e: quantified path patterns.
- 5f: `shortestPath` and `allShortestPaths`.
