# Converge the openCypher paths, step 4b: path variables

**Goal:** `MATCH p = (a)-[:R]->(b)-[:S]->(c)` runs on the optimizer: same rows, and no slower. Tier 2 item 5 of `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`. Base: `main` at `291d2ebfee` or later.

Today the optimizer takes a named path only when it is one variable-length hop. Any other named path keeps every `MATCH` of its run on the steps.

## Scope
- **In:** the route `PATH_VARIABLE`, wherever a `MATCH` already reaches the optimizer: `p = (a)`, fixed hops, fixed and variable-length hops mixed, several named paths, `OPTIONAL MATCH`, subquery bodies, statements that write. Also `ACYCLIC` patterns of several parts, which the parser names itself.
- **Stays on the steps:** `shortestPath`, quantified paths, a path an earlier clause bound, and a named path with a shape the gate refuses for another reason, such as `(a:A:B)` or a disconnected pattern of several hops.
- **Not here:** deleting `ExpandPathStep` and `ZeroLengthPathStep`. They still serve the shapes above, so they go with those. The design doc says item 5 deletes them, and gets corrected.

## What was measured
The named path (steps today) against the same pattern with its relationships named and returned (optimizer today), on 10,000 nodes and 50,000 relationships, best of 9 runs. The rows are the same in number. The optimizer column does not build the path, so it shows what the plan costs, not the final result.

| Shape | Named path, steps | Same pattern, optimizer |
|---|---|---|
| One hop | 34.8 ms | 35.9 ms |
| Two hops | 263.6 ms | 292.5 ms |
| Two hops, the far end found by an index | **194.3 ms** | **0.3 ms** |
| Two hops, `WHERE` on the middle node | **204.8 ms** | **4.5 ms** |
| One fixed hop, then `*1..2` | 20.1 ms | 19.2 ms |
| `p = (a:A)` | 3.4 ms | 2.3 ms |
| Two hops, `p` never read | 335.9 ms | 245.0 ms |
| Two hops, `p` never read, over a graph view | **343.7 ms** | **78.4 ms** |

The steps walk a named path from one of its ends. The optimizer can start anywhere, which is the gain. The risk is the plain two-hop walk, where it is already 11% behind before it builds the path.

## Design
1. **The path is built once, at the end.** The hops run in the order the optimizer picks and bind their nodes and relationships. A new operator, `BindPath`, then puts them together in the order the query wrote. It runs after every filter that does not read the path, so a row that is dropped never builds one.
2. **Each hop of a path that is read binds its relationship.** An anonymous one gets a name no query can write. A variable-length hop binds its part of the path under such a name, with the operator that exists. `BindPath` removes those names from the row.
3. **No graph view for these hops**, as on the steps: a view holds no relationship records. Nodes of the path count as read, so none is left unloaded.
4. **A path nobody reads is not built.** The pattern is planned as if it had no name. `RETURN *`, `WITH DISTINCT *` and a body that may read any name count as reading it, and so does any statement that writes. A `WITH *` only hands it on: what comes after it decides. `ACYCLIC` always needs its path.
5. **`ACYCLIC`** is checked by `BindPath` itself, with the check the step has now (`AcyclicPathCheckStep.repeatsAVertex`).
6. **A named single node** has no hop, and today the logical plan learns path names only from hops. It gets a list of the named paths, which the checks for "this condition reads a path" use too.
7. **The single variable-length hop** keeps its operator, and gains only point 4.

8. **Added after the review of the branch:** a run of `MATCH` clauses ends where a path it assembles is read before the next clause, and the filter of a variable-length hop may read only its own relationship and the input row. See "Done in step 4b" in the design document.

## Main risks
- **A path in the wrong order or direction**, when a hop is walked backwards or the plan starts in the middle. Loops, undirected hops and parallel relationships are where it would show.
- **`WHERE` on the path tested too early**, before `BindPath`. Such a condition must stay above it in every kind of plan, joins included.
- **Writes:** after a `SET` or `DELETE` the path must show the same records as on the steps.
- **The plain two-hop walk gets slower.** Building the path in one go saves the copy the steps make at each hop. If that does not close the gap, the operator is tuned before the gate opens.
- **Tests that lose their subject.** Step 4a moved about 45 older tests to a path variable, to keep them on the steps. They would silently test the optimizer. They switch to a test helper that forces the steps, which later moves cannot undo.

## Commits, one PR
1. This plan.
2. The test helper that forces the steps, and those tests moved to it.
3. Tests on today's code, before the move: rows on both paths for every shape in scope, in both directions and from each possible start, with loops, parallel and undirected relationships, zero length, `nodes(p)`, `relationships(p)`, `length(p)`, `WHERE` on the path, null and repeated input, `LIMIT`, `ACYCLIC`, bodies, `UNION`, writes, a restricted user, a linked database. And the benchmark.
4. `BindPath`, and the gate opens.
5. Paths nobody reads are not built.
6. Design doc: "Done in step 4b". The route `PATH_VARIABLE` is deleted.

## Checks
- **Suites:** engine unit tests (openCypher, TCK, graph, database, SQL executor, functions), `census`, `integration`, Gremlin, GraphQL and Bolt, on the final commit. The other server modules are left to CI.
- **Shadow census:** no unexplained difference on the moved shapes. In the last census the route held 387 statements and 14 segments of the engine tests, and 72 statements of the TCK. Part of the 387 are the tests that commit 2 moves.
- **Benchmark** before and after, 4 alternating pairs. A shape more than 5% slower is fixed, or listed in the PR.
- **Each part undone once** to prove that a test catches it, then one independent review of the branch **before** the PR is opened.
