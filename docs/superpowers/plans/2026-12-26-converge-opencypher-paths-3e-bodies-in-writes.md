# Converge the openCypher paths, step 3e: a `MATCH` in a subquery body, in a statement that writes

**Goal:** in a statement that writes, the `MATCH` clauses in the body of a `CALL { }`, `EXISTS { }`, `COUNT { }` or `COLLECT { }` run on the optimizer: same rows, same graph afterwards, and no slower. Base: `main` at `6c7a67ee22` or later.

## Scope
- **In, part A:** a body that only reads, in a statement that writes: `MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) } SET a.x = 1`.
- **In, part B:** a `CALL` body that writes: `UNWIND $rows AS r CALL (r) { MATCH (n:T {id: r.id}) SET n.x = r.x }`. Its own `MATCH` runs follow the rules of step 3c.
- **Included in both:** `UNION` branches, nested bodies, `CALL { } IN TRANSACTIONS`.
- **Stays on the steps, under the routes that exist:** a `MATCH` after a write in the same body (`MATCH_AFTER_WRITE`), and the *outer* `MATCH` whose rows reach a body that writes (`WRITES_IN_A_BODY`). Also what 3a-3d leave there: `OPTIONAL MATCH`, a `MATCH` after a `CALL`, a relationship bound outside, a range read from the row, a parallel worker.
- **Not here:** #16004, and one heap tracker shared by a statement and its bodies.

## What the code does today
- `SubqueryPlans` exists only for a statement that cannot write. Without it, a body gets no physical plan.
- `CorrelatedSubqueryRunner.planFor` then makes a new `CypherExecutionPlan` per outer row. `SubqueryStep` keeps its plan, but builds the step chain again per row.
- The optimizer asks `statement.isReadOnly()` in about ten places (range reads, buffers that reload records, fused view hops, loaded relationships). For a body, `statement` is the body: one that only reads answers "read-only" although the statement around it writes.
- `keepJoinTables` keeps tables and rows for the next outer rows. A write of an earlier outer row must be visible to the next one, so nothing may be kept here.

## Design
1. **The plan is kept, the chain is not.** The physical plan of a body holds no rows, so it is planned once and kept in the plan cache. The step chain and its context stay new for every outer row, as today, so nothing read for one row reaches the next.
2. **The body knows that its statement writes, when it runs.** Kept tables and rows live in the context of the body, which is new for every outer row here, so nothing outlives a row and the plan is the same as in a statement that only reads: no flag in the planner or in the cache key. Within one run of a body that only reads nothing writes, so the `isReadOnly()` checks of the optimizer may ask about the body. The one exception is a hop between two bound nodes, which must load the relationship it hands out: it asks its context.
3. **Views.** A body may run after a write of the same statement, and a view would not show that write. The body reads no view once the transaction holds changes. It may read one before that. A body that starts after a batch of `IN TRANSACTIONS` committed reads the views as that commit left them, and a kept plan is made again when the schema changed, or a view it reads can no longer be used.
4. **Part B uses the segment rules of step 3c** (`segmentRoute`, `readRangesFirstWhereWritten`), with the seed row as input. The eager barriers come from the clauses, so they do not change.

## Main risks
- **Stale reads:** a body run for row 2 that does not see what row 1 wrote, or a key that is looked up and written by the same body.
- **Halloween:** a body that creates what its own `MATCH` reads must end, and create what the steps create.
- **Deleted or relabelled nodes** in the seed row.
- **Speed with many outer rows:** the lookup of the plan is paid per row, and an unindexed lookup reads its label per row, as on the steps. Neither may get slower.
- **An error midway** must leave the graph as it was.

## Commits, one PR
1. This plan, in `docs/superpowers/plans/`.
2. Tests on today's code: the both-paths harness forces each path inside a body of a writing statement and compares the graph too; a pin test per risk above; benchmark shapes for A and B with 1 and 10,000 outer rows.
3. Parts A and B: with no flag needed, one change opens both.
4. Design doc: "Done in step 3e", with what stays. `GatelessPlan` keeps only what still has no gate.

## Checks
- **Suites:** engine unit tests (openCypher, graph views, SQL, TCK), `census`, `integration` and Gremlin, run again on the final commit. Server modules one fork at a time, or left to CI.
- **Shadow census:** statements that write are compared by rows and by graph; 0 differences on a moved shape.
- **Benchmark** before and after, 4 alternating runs each. A shape more than 5% slower is fixed, or listed in the PR.
- **Each fix undone once** to prove that a test catches it, then one independent review of the branch.
