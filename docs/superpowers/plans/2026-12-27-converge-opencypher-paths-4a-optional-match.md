# Converge the openCypher paths, step 4a: `OPTIONAL MATCH`

**Goal:** `OPTIONAL MATCH` runs on the optimizer: same rows, and no slower. Tier 2 item 4 of `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`. Base: `main` at `3d6807eef6` or later.

Today one `OPTIONAL MATCH` keeps every `MATCH` of its statement on the steps, the required ones too.

## Scope
- **In:** the route `OPTIONAL_MATCH`, wherever a `MATCH` already reaches the optimizer: a statement that reads or writes, an `OPTIONAL MATCH` that opens the statement or follows another clause, several in a row, a `MATCH` after one, the body of a subquery.
- **Stays on the steps:** a statement in which any `MATCH` has a shape the gate refuses today, such as a path variable or a quantified path. As now, that keeps the whole statement there. Also what earlier steps leave there: a `MATCH` after a write, after a `CALL`, or on a relationship bound before.
- **Not here:** `OPTIONAL CALL`, and deleting `OptionalMatchStep`. The step still serves the shapes above, so it goes when they do. The design doc says item 4 deletes it, and gets corrected.

## What was measured
The same clause as a `MATCH` (optimizer today) and as an `OPTIONAL MATCH` (steps today), on 10,000 nodes and 55,000 relationships, best run of each. In all but the last row both return the same rows, so the difference is the path.

| Shape, for each input row | `MATCH`, optimizer | `OPTIONAL`, steps |
|---|---|---|
| One hop | 22.9 ms | 21.8 ms |
| One hop, `WHERE` on the far node | 17.8 ms | 26.6 ms |
| Two hops | 53.8 ms | 63.1 ms |
| Two hops, over a graph view | 11.0 ms | 29.2 ms |
| Lookup by an indexed key | 4.0 ms | 5.9 ms |
| Lookup by a key with no index | 1.4 ms | 2.5 ms |
| One hop, 8 input rows per start node | **110 ms** | **72 ms** |
| Both ends bound, 3,600 pairs, 7 connected | 2.3 ms | 4.6 ms |

The steps win where input rows repeat the start node: they remember the matches of the last one (#11083). The optimizer has to do the same.

## Design
1. **Each `OPTIONAL MATCH` is a run of its own.** `MatchSegment` ends a run of `MATCH` clauses where an `OPTIONAL MATCH` starts and where it ends. The runs are planned one by one, as those around a `WITH` are, so the `WHERE` of an `OPTIONAL MATCH` cannot filter the rows before it. A `MATCH` after one drops the rows whose node is null, which `InputRows` does already.
2. **The clause is run once over all input rows, not once per row.** The step that runs the segment numbers the input rows with a name no query can write. A number missing from the output is an input row with no match: it is handed on with null for the names the clause binds. This works only if a segment keeps the order of its input rows. The design says its joins do, and commit 2 tests it for every operator a segment can hold.
3. **A repeated input row reuses the matches of the one before it**, under the rules of the steps: only in a statement that cannot write, and at most 10,000 remembered matches. The key is what the clause reads of the row (`DistinctSemiJoin.matchMemoKey`).
4. **With no input rows** an `OPTIONAL MATCH` that finds nothing gives one row of nulls. In a subquery body the seed row is the input.
5. **The shortcuts stay first:** the count and degree shortcuts for `OPTIONAL MATCH` and the anti-join rewrite are tried before the segment plan, as today. Each is pinned by name.
6. **Rewrites that drop or merge rows** (distinct ends, fused hops, an index order that replaces a sort) decline such a run, or are shown to keep every input row.

## Main risks
- **A lost or doubled input row**, if an operator changes the order or drops the number. The step fails the statement when a number goes backwards, rather than answer wrongly.
- **Null and wrong-type input:** a null node, a value that is not a node, or a node without the label gives a row of nulls, where a `MATCH` gives none.
- **Memory:** input rows wait until the plan has passed them. Only the rows read ahead may wait, never the whole input.
- **`LIMIT`:** the plan must not read much more input than the steps do.
- **Writes:** the barriers between reads and writes are decided from the clauses. A test compares the graph afterwards on both paths.
- **The required `MATCH` moves too**, so its plan can change in every statement with an `OPTIONAL MATCH`. The benchmark covers such statements.

## Commits, one PR
1. This plan.
2. Tests on today's code, before the move: rows on both paths for one to three `OPTIONAL MATCH`, a `MATCH` after one, `WHERE` on old and new names, null input, repeated input, no input, both ends bound, variable length, views, `LIMIT`, aggregation, bodies, `UNION`, writes, errors, a restricted user, a linked database. Also the order test of design point 2, and the benchmark.
3. `MatchSegment` splits the runs, and the step gives the rows of nulls. The gate opens.
4. The memo for repeated input rows.
5. Design doc: "Done in step 4a". The route `OPTIONAL_MATCH` is deleted.

## Checks
- **Suites:** engine unit tests (openCypher, TCK, graph, database), `census`, `integration`, Gremlin and GraphQL, on the final commit. Server modules are left to CI.
- **Shadow census:** no unexplained difference on the moved shapes. The route held 3,398 statements of the engine tests and 69 of the TCK when it was measured on 2026-12-19.
- **Benchmark** before and after, 4 alternating pairs. A shape more than 5% slower is fixed, or listed in the PR.
- **Each part undone once** to prove that a test catches it, then one independent review of the branch **before** the PR is opened.
