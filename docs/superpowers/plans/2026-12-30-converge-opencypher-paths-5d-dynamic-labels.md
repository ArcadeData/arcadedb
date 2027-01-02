# Converge the openCypher paths, step 5d: dynamic labels and nameless nodes with properties

**Goal:** a `MATCH` with a dynamic label, or with a nameless node that has a property map, is planned by the optimizer: same rows, and no slower. Item 8 (Tier 3) of `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`. Base: `main` with #16323 and its follow-up on user-defined functions.

| Shape | Example | Route today |
|---|---|---|
| Label from a parameter or a literal | `MATCH (n:$($label) {id: $id}) RETURN n` | `NODE_WHERE_OR_DYNAMIC_LABELS` |
| Label from the input row | `UNWIND $rows AS r MATCH (n:$(r.label) {id: r.id}) SET n.x = r.x` | the same |
| Label from another node, or its own | `MATCH (a:A)-[:R]->(b:$(a.kind)) RETURN b` | the same |
| Nameless node with properties | `MATCH (:A {id: 1}) CREATE (:B)`, `MATCH p = ({id: 1}) RETURN p` | `ANONYMOUS_NODE_PROPERTIES` |

## What is already done, or dead
- **`WHERE` inside a node** needs no work: the parser moves it to the `WHERE` of the clause (#5464). Only dynamic labels still reach that gate, because the parser writes their check as a `WHERE` of the node and keeps the labels on the node too.
- **`(n $props)` and `[r $props]`** in a `MATCH` are refused by the parser, so `NODE_PROPERTIES_PARAMETER` and `RELATIONSHIP_PROPERTIES_PARAMETER` can never be the answer.

## What was measured
A prototype of the change below, against the steps in the same build:

- **Rows and graph:** 1,096 statements (27 label expressions, up to 5 filters, 32 patterns and tails, `OPTIONAL MATCH`, subqueries and writes included) on two random graphs of 26 and 262 nodes. No difference, and none stays on the steps.
- **Tests:** TCK 3,897, 0 failed. In about 25,000 openCypher and related tests, 13 failures check the old route or plan and are to be updated. One is real: a dynamic label that names a time-series type no longer fails (point 4 of the change). The other 3 come from running the classes outside Maven, and fail without the change too.
- **Opening the gate is not enough.** The label is then only a filter, and the plan reads every node to find it: `MATCH (n:$($l) {id: 400})` goes from 0.015 to 12 ms on 120,000 nodes, and grows with the graph.

Time in ms, best of repeated runs, 20,000 nodes in 4 indexed types and 100,000 in one with no index:

| Statement | Steps | Prototype |
|---|---|---|
| `(n:$($l))` | 1.58 | 1.16 |
| `(n:$($l) {id: 400})` | 0.015 | 0.014 |
| `(n:C\|$($l) {id: 400})` | 1.37 | 0.003 |
| `(a)-[:R]->(b:$($m) {id: 401})` | 44.0 | 0.003 |
| `(a:$($l))-[:R]->(b:$($m)) WHERE b.x = 7` | 5.9 | 0.93 |
| `(b:$(a.lab)), (a:A {id: 400})` | 143 | 1.3 |
| 1,000 rows, `(n:$(r.l) {id: r.id})` | 1.43 | 1.40 |
| the same with `SET n.y = 1` | 5.2 | 4.8 |
| `(n:$any($ls))`, two labels | 13.0 | 13.7 |

No other shape that answers rows was slower. The last one of the table is measured again.

## The change
1. **Labels known before the statement reads anything** (parameters and literals only): resolved when the statement is planned, and planned as if they were written. All of the optimizer applies: index, range, the best end to start from. A value that is no label (`$(5)`) is not resolved there, so the error comes when a row reaches it, as today.
2. **The plan cache** keeps one plan per set of resolved labels, for a whole statement, for each `UNION` branch and for a subquery body. Without it the plan of the first label answers for the next one: the first prototype counted 0 instead of 5 in a `CALL { }`.
3. **Labels read from the row:** the join that looks a node up for each input row (`MultiTypeIndexNestedLoopJoin`) resolves the labels for the row and seeks or reads only their types. It is used whenever the left side holds what the label reads. Otherwise the label is a filter on the hop, as the steps do.
4. **What the steps ask of a resolved label** is asked by the plan too: that the user may read the type, and that it is no time-series type.
5. **Nameless nodes with properties** get a name made up by the plan, so their property map can be a filter. Without it the filter is lost: `MATCH (:A {x: 1})` answered 100 rows instead of 20.
6. **Gate:** the four routes go away. The two parameter ones go with a test that the parser refuses these patterns.

## Main risks
- **A plan reused with another label**, or by a user with other rights. Tests run each statement with labels A, B, A, one that does not exist and a list, for all kinds of body, and with a user who may read only one of the types.
- **Many different labels** fill the plan cache. A label that is no type of the schema is planned and not cached, so the number of plans is bounded by the types and the lists of them in use. The cache keeps its size limit.
- **A type created later** under a label that did not exist: schema changes empty the cache already. Tested.
- **The read/write barriers** treat a dynamic label as any label. That stays, so a barrier can only be too careful.
- **An optimizer failure** on these runs now reaches the user in a statement planned by its runs, as for every moved shape.

## Left as it is
- Dynamic relationship types (`[r:$('R')]`) are planned already.
- The count shortcuts still do not take a dynamic label, and the statement goes to the plan.
- These routes stay, they are not of item 8: `DISCONNECTED_INLINE_RELATIONSHIP_PREDICATE`, `RELATIONSHIP_FILTER_READS_THE_PATTERN`, `NAME_BOUND_BY_LATER_CLAUSE`, `FILTER_JOINS_ON_A_PATH`, `RELATIONSHIP_BOUND_BEFORE`, `RANGE_FROM_THE_INPUT_ROW`, `FUNCTION_THAT_MAY_WRITE`, `MATCH_AFTER_COMMITTED_BATCHES`, `UNKNOWN_COLUMNS_OF_A_CALL`. The design has no step for them, and the last step cannot delete the old path while they are there. Proposed below as 5g.

## Commits, one PR
1. This plan.
2. Tests on today's code, on both paths: the grid as a parameterized test, labels that change between executions, rights, errors, and the benchmark.
3. Nameless nodes, and the two dead routes.
4. Labels resolved when planning, with the plan cache.
5. Labels read from the row, and the gate.
6. Design doc: "Done in step 5d".

## Checks
- All engine test classes, TCK, `census`, `integration`, Gremlin, GraphQL and Bolt, on the final commit.
- **Shadow census** and **random statements** with these shapes: rows and graph compared on both paths.
- **Benchmark** before and after, 4 alternating pairs. A shape more than 5% slower is fixed, or listed in the PR.
- **Each part undone once** to prove that a test catches it, then one independent review before the PR is opened. The merge waits for CI and for CodeRabbit, its last comment included.

## After this, in Tier 3
- 5e: quantified path patterns.
- 5f: `shortestPath` and `allShortestPaths`.
- 5g (new): the routes listed above.
