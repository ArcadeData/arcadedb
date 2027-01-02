# Step 5g of #15593: the patterns the optimizer still refuses

**Goal:** no `MATCH` goes to the steps because of the shape of its pattern or the names it reads. Same rows but for the bugs listed below, and no slower.

**Spec:** `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`, item 11.

## Item 11 becomes three steps
What is left has three causes, and each needs its own mechanism.

| Step | Routes | What they need |
|---|---|---|
| **5g** (this plan) | `RELATIONSHIP_FILTER_READS_THE_PATTERN`, `DISCONNECTED_INLINE_RELATIONSHIP_PREDICATE`, `FILTER_JOINS_ON_A_PATH`, `NAME_BOUND_BY_LATER_CLAUSE`, `GROUP_NAME_BOUND_TWICE`, `RELATIONSHIP_BOUND_BEFORE`, `DISCONNECTED_MULTI_HOP`, `LINE_OF_A_CSV` | a filter judged only where the names it reads are bound |
| **5h** | `RANGE_FROM_THE_INPUT_ROW`, `FUNCTION_THAT_MAY_WRITE`, `MATCH_AFTER_COMMITTED_BATCHES`, and the decline `NON_DETERMINISTIC_PREDICATE_ON_A_FREE_PART` | a plan that runs once for each input row, and shares nothing between rows |
| **5i** | `UNKNOWN_COLUMNS_OF_A_CALL`, and the declines `VALUE_THAT_IS_NO_LABEL`, `LABEL_KNOWN_ONLY_AS_IT_RUNS` | a plan made when the first row arrives |

Then the last step, which deletes the old path. `CALL_OR_FOREACH`, `MATCH_AFTER_NON_MATCH`, `WRITE_AFTER_ROW_SOURCE` and `SEVERAL_MERGES_OR_MERGE_WITH_DELETE` only say that a statement is planned by its runs, and go with it.

## What it gains
A prototype with these gates open and nothing else changed. 20,000 nodes, 40,000 relationships, an index on `id`, best of 5, ms:

| Statement | Steps | Plan |
|---|---|---|
| `MATCH (a:A)-[r:R]->(b)-[s:R WHERE s.w > r.w]->(c:B {id: 501})` | 39.20 | 0.21 |
| `MATCH (a)-[r:R*1..3 WHERE r.w > b.x - 4]->(b:B {id: 501})` | 62.45 | 0.07 |
| `MATCH (a:A)-[r:R]->(b:B {id: 501}), (c:A)-[s:R WHERE s.w < b.x + 9]->(d:B {id: 11})` | 32.58 | 0.24 |
| `MATCH p = (a:A)-[:R*1..2]->(b:B {id: 501}), (d:B {id: length(p)})` | 35.69 | 0.14 |
| `MATCH (a:A {id: 10})-[r:R*1..2]-(b:B) WITH b, r MATCH (c:A)-[r*]-(b)` | 20.48 | 0.17 |
| `MATCH (a:A)((m)-[r:R]->(n)){1,2}(b:B {id: 501}) MATCH (c:A)((m)-[r:R]->(n)){1,2}(b)` | 173.36 | 0.14 |

The first three return no row in this data, on both paths, so they show the cost of the walk and not that the rows agree. A filter judged too early would be fast too. The numbers are an upper bound, to be measured again on the finished code.

These shapes are rare: each appears 1 to 42 times in the engine's openCypher tests. They matter because one of them is enough to keep the old path alive.

## Wrong when only the gate is opened
Measured on the prototype; each becomes a test first.

1. `MATCH (a:A)-[:R]->(b)-[s:R WHERE s.w < a.x]->(c:B {id: 501})` loses its row: walked from `c`, the filter is judged before `a` is known.
2. `MATCH (a:A {id: 10}), (b:B {id: 11})-[s:R WHERE s.w < a.x + 5]-(c)` loses all rows: the hop is planned on its own, without `a`.
3. `MATCH (a:A {id: 10}) WHERE EXISTS { MATCH (b:B {id: 11}) WHERE b.x > 0 } MATCH (a)-[:R]-(b)` loses all rows: the `b` of the body is taken for the `b` of the second `MATCH`. The same with a pattern comprehension.
4. `LOAD CSV ... AS row MATCH (a:A) WHERE a.id = linenumber() * 2` loses all rows: no variable says that the filter reads the row.

## Design
1. **The filter of a fixed hop that reads another name of the pattern becomes a condition of its clause.** `-[s:R {w: r.w}]->` is `WHERE s.w = r.w`, and an inline `WHERE` is one already. The optimizer puts a condition where its names are bound, and picks an index by it. A hop with no name gets one the query cannot write. This covers both relationship routes, and an `OPTIONAL MATCH`, whose filter belongs to the clause too.
2. **The filter of a variable-length hop** is judged by the walk when what it reads is bound before, and on the finished row otherwise, for each relationship of the list. The rules are those of `QuantifiedPathConditions` (5e). A walk with no upper bound does not start from an end that costs it a condition.
3. **A filter that joins on a path.** What looks a node up by `length(p)` comes after the path, as the parts of a run already do since 5e. The statement is planned by its runs.
4. **A name a later clause binds.** The run of `MATCH` clauses ends after the clause whose `WHERE` reads the name, so the later name is not on the row yet. `MatchSegment` does this already for a path.
5. **A group that binds a name twice.** The run ends between two clauses that do. Inside one clause each group has names of its own in the plan, and the last one written gives its value to the row, as on the steps.
6. **A list of relationships or a path the row holds already.** The list is matched as the steps match it: the walk must follow exactly those relationships. A path bound twice is refused by the parser or by the steps today; the plan gives the same error.
7. **Patterns of several hops that share no node** are joined as the parts of a run are.
8. **`linenumber()` and `file()` read the row of the `LOAD CSV`.** They count as names of the input row, so a filter with one is judged where the row is.

## Risks
- **Errors.** A filter moved to the clause can be judged on other rows, so `10 / r.w > 1` may fail where it did not. It keeps its place among the conditions of its hop, as in 5e.
- **Relationship uniqueness** is per clause. Ending a run earlier must not change which hops have to differ.
- **Loss of pruning.** A filter judged late lets a walk grow. The benchmark has a hop with many matches behind each filter.
- **A `null`** in a property map matches nothing, and neither does `s.w = null`; both are tested.

## Commits, one PR
1. This plan, and the design doc with item 11 split.
2. Tests of every shape on both paths, with the four cases above.
3. Relationship filters (design 1 and 2).
4. Runs that end earlier, and parts in order (3, 4, 5, 7).
5. Lists of relationships held by the row, and the line of a CSV (6, 8).
6. Benchmark, and the design doc: "Done in step 5g".
7. A test of `shortestPath()` over lightweight edges, asked for by the review of #16396.

## Checks
- `CypherMatchLastRoutesTest` (new): each shape on the plan and on the steps, and against the same filter written in the `WHERE` of the clause.
- `LegacyRouteTest`: the eight routes are gone from the enum.
- Random statements made of these shapes, plan against steps, also with writes and with a graph analytical view. It is run on the prototype too, to see that it finds the four cases above. The random checks of 5f missed a bug because they never wrote its shape, so each shape here gets a template of its own.
- All engine test classes, TCK, `census`, `integration`, Gremlin, GraphQL and Bolt on the final commit.
- Benchmark before and after: a shape more than 5% slower is fixed or listed in the PR.
- One independent review before the PR, and CodeRabbit's review of the last commit before the PR is called ready.

## After
**5h.** Opening its gates naively costs: `UNWIND range(1, 300) AS k MATCH (n:A) WHERE n.id > k AND n.id < k + 3` goes from 2.3 to 44 ms on 2,000 nodes, as each row reads the label instead of the index range.

**5i.** Our own tests use `CALL abs(1) YIELD *` to force the steps (`LegacySteps.FIRST_CLAUSE`). They need another way first.

**The last step** also waits for a release whose field reports show no optimizer failure, so it may not fit 27.1.1.
