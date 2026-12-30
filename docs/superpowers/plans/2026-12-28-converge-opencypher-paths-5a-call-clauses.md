# Converge the openCypher paths, step 5a: MATCH before and after a CALL that only reads

**Goal:** a statement with a `CALL` keeps its `MATCH` clauses on the optimizer: same rows, and no slower. First part of item 7 (Tier 3) of `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`. Base: `main` at `70a7b6239e` or later.

| Shape | Example | Today |
|---|---|---|
| `MATCH`, then a procedure | `MATCH (a:A) CALL algo.bfs(a, 'R', 'OUT', 2) YIELD node RETURN node` | the whole statement is on the steps |
| A procedure, then `MATCH` | `CALL db.labels() YIELD label MATCH (n:A) ...` | on the steps |
| A subquery, then `MATCH` | `MATCH (a) CALL (a) { ... RETURN c } MATCH (a)-->(b)` | the second `MATCH` is on the steps |

This is the largest group left. The shadow census of step 4c counted 1,290 statements and 1,229 runs of `MATCH` clauses under `CALL_OR_FOREACH`, writes included. The next one, `MATCH_AFTER_WRITE`, has 489 runs.

## Why only the reads
Item 7 was one step in the design. Two prototypes that only open the gate ran the openCypher tests and the TCK:

| Prototype | Tests that failed | Kind |
|---|---|---|
| `CALL` that only reads | 55 | No wrong rows found. Nearly all check that a plan is made of steps, and use `CALL { RETURN 1 AS one }` to stay there |
| Also `FOREACH`, bodies that write, and `MATCH` after a write | 45 more, one of them in the TCK | Wrong rows among them: a `MATCH` that misses what the write before it created, or sees what later rows created |

The second group needs a rule for which writes a run sees, so it is step 5b with a plan of its own.

## What was measured
4,200 nodes and 22,000 relationships, median of 2 runs before and 2 after, with the first prototype.

| Shape | Change | With a graph view |
|---|---|---|
| Subquery first, then a pattern found by its far end | -33% | -42% |
| Procedure first, the same pattern | -30% | -31% |
| Subquery gives the ids, then `MATCH` by index | -20% | -2% |
| Procedure gives the node, then a hop | -18% | -19% |
| `MATCH` by index, then a procedure | -9% | -10% |
| `MATCH` by the far end, then a subquery | +6% (1.54 to 1.63 ms) | +24% (0.33 to 0.41 ms) |
| The other shapes | -8% to +3% | -29% to +4% |

The +24% is the one to explain before the PR.

## Design
1. **The gate.** A statement refused for `CALL_OR_FOREACH` is planned by its runs of `MATCH` clauses, as one with a `WITH` is. `segmentRoute` lets a run through after a `CALL` of a procedure that only reads and after a subquery that only reads. `SimpleCypherStatement.isWriteProcedureCall` and `isReadOnly()` decide, as they do for the write barriers.
2. **The names on the row.** `MatchSegment.scopeAfter` is not exact after a `CALL` today, and has to be: every column of a `YIELD`, and every column of a subquery, `RETURN *` and `UNION` included. Where the names cannot be told, the run stays on the steps.
3. **What stays on the steps:** a run after a `FOREACH`, a write procedure or a body that writes. They have the route a run after any other write has, `MATCH_AFTER_WRITE`. A run after a `CALL` whose columns only the run knows (a `YIELD *`, or no `YIELD`, of a function) has a new one, `UNKNOWN_COLUMNS_OF_A_CALL`.

## Main risks
- **A name the planner does not know is on the row.** It would plan a bound node as a free one, and return too many rows. The tests cover `YIELD x AS y`, `RETURN *`, `UNION` bodies and a yielded name that a later `MATCH` uses for a node, a relationship or a path.
- **A statement that writes after the `CALL`.** The barriers are planted per clause and have to stay where they are: `MATCH ... CALL ... MATCH ... SET`.
- **`LIMIT`.** A `CALL` runs as its rows are read. A run that reads its input in larger parts could call a slow procedure more often than needed.
- **An optimizer failure** on these runs now reaches the user, as for every moved shape.

## Commits, one PR
1. This plan.
2. Tests on today's code, on both paths: the shapes above with the cases under "Main risks", and the benchmark.
3. The tests that use `CALL { RETURN 1 AS one }` to stay on the steps move to `LegacySteps`, which forces them.
4. The gate, the names and the route.
5. Design doc: "Done in step 5a", with item 7 split in two.

## Checks
- **Suites:** engine unit tests, TCK, `census`, `integration`, Gremlin, GraphQL and Bolt, on the final commit.
- **Shadow census** and **random statements** with these shapes, compared on both paths.
- **Benchmark** before and after, 4 alternating pairs. A shape more than 5% slower is fixed, or listed in the PR.
- **Each part undone once** to prove that a test catches it, then one independent review **before** the PR is opened.

## After this, in Tier 3
- 5b: `FOREACH`, bodies that write, and `MATCH` after a write.
- 5c: a `WHERE` inside a node and dynamic labels (89 in the census), with the small leftovers.
- 5d: quantified path patterns (165).
- 5e: `shortestPath` and `allShortestPaths` (250).
