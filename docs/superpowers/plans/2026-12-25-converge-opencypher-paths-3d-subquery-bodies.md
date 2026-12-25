# Converge the openCypher paths, step 3d: a `MATCH` in a subquery body, in a statement that only reads

**Goal:** the bodies of `CALL { }`, `EXISTS { }`, `COUNT { }` and `COLLECT { }` plan their `MATCH` clauses on the optimizer, with the same rows and no slower. Today they always run on the steps: `SubqueryStep`, `CorrelatedSubqueryRunner` and the seeded `UNION` branches build their plan with no physical plan.

## Scope: statements that only read
- **In:** all four kinds of body, their `UNION` branches, nested bodies, and every run of `MATCH` clauses in them that `segmentRoute()` accepts.
- **Out, for a PR 5:** any body in a statement that writes. An `EXISTS`, `COUNT` or `COLLECT` body is planned again for every outer row there, so the optimizer would run once per row. Steps 3a-3c were split the same way: reads first, then writes.
- **Also on the steps:** a body run by a parallel worker (planned per row too), and what the gate refuses today: `OPTIONAL MATCH`, `MATCH` after `CALL`, a relationship bound outside, a range read from the row. Each gets a named route.
- **Unchanged:** the count push-downs, which are tried before any plan, as now.

## Design
- **The seed row is the input.** The body is planned by its segments (#15769), and the outer row reaches the plan through the existing `InputRows` leaf.
- **`MatchSegment` learns the seed names.** Its scope starts empty today. It has to start with the outer names, and keep them after a `WITH` where they are global to the body (`withSeedGlobalToBody`).
- **A body that is one `MATCH` still needs its input.** `forSegment` plans a segment that covers the whole statement as if nothing came before it, which would ignore the outer row.
- **Planned once per statement run,** kept in `SubqueryPlans` or `SubqueryStep` with the set of seed names it was made for. A different set gets a new plan.
- **The chain is still reused per outer row:** `OptimizedSegmentStep` joins `RE_RUNNABLE_STEPS`.

## Main risks
- **Quadratic lookups.** The steps keep a hash of an unindexed scan across outer rows (`scanHashIndex`). `ValueHashJoin` would build it again for each one. The build side must be kept across runs, or that shape stays on the steps under a named route.
- **Early stop.** `EXISTS` asks for one row. A join must not read a whole label before it answers, and a run left half read must be closed, not collected in `openRuns`.
- **Planning cost** for a body that runs once or a few times over little data.
- **Seed values that are not nodes:** null, a map, a relationship, or a node with another label.
- **Errors and permissions:** same answer as on the steps, also for a user who cannot read a type.

## Commits, one PR
1. This plan, in `docs/superpowers/plans/`.
2. Tests on today's code: the both-paths harness learns to force each path inside a body, pin tests for the risks above, and a benchmark (1 and 10,000 outer rows; indexed, unindexed, bound node expanded, uncorrelated; all four kinds).
3. Seed names in `MatchSegment` and the optimizer, with the route still closed.
4. Joins that are safe and fast when run again for each outer row.
5. The route opens. `GatelessPlan` keeps only what still has no gate.
6. Design doc: "Done in step 3d", with what stays on the steps.

## Checks
- The openCypher and graph view tests, the SQL and engine tests, every other class that runs Cypher, the TCK and `census`.
- The shadow census: 0 rows that differ on a moved shape.
- Benchmark before and after, alternating, 4 runs each. A shape more than 5% slower is fixed or listed in the PR.
- Each fix undone once to prove a test catches it, and one independent review of the branch.

**Spec:** `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`, Tier 1 item 2.
