# Converge the openCypher paths, step 4c: disconnected patterns, repeated relationships, label conjunctions

**Goal:** the last three shapes of Tier 2 run on the optimizer: same rows, and no slower. Item 6 of `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`. Base: `main` at `4a01da3336` or later.

| Part | Example | Engine tests on this route | TCK |
|---|---|---|---|
| A. Disconnected patterns across `MATCH` clauses | `MATCH (a)-->(b) MATCH (c)-->(d)` | 71 | 4 |
| B. A relationship named again | `MATCH (a)-[r]->(b) MATCH (b)<-[r]-(c)` | 105, and 94 where an earlier clause bound it | 18 |
| C. Several labels at once | `MATCH (n:A:B)` | 257 | 2 |

The counts are statements and segments of the shadow census of step 4b. The 94 include paths bound before, which stay on the steps.

## What was measured
11,200 nodes and 50,000 relationships, median of 5 or 9 runs. The last column is the same question in a spelling the optimizer takes today.

| Shape | Steps | Optimizer |
|---|---|---|
| A. joined by an index, `c.id = b.id` | 8.5 ms | 4.9 ms |
| A. joined by an index, on the far node | **5,588 ms** | **2.2 ms** |
| A. joined by a value with no index | 293 ms | 16 ms |
| A. not joined, one side found by an index | 157 ms | 91 ms |
| A. the selective clause written last | **5,736 ms** | **199 ms** |
| B. `r` again, other end found by an index | 116 ms | not measurable today |
| C. `(n:A:B)`, all of them | 0.61 ms | 0.36 ms from `B`, 1.78 ms from `A` |
| C. `(n:A:B {id: 10005})` | 0.09 ms | 0.05 ms |
| C. `(m:A)-->(n:A:B {id: 10005})` | **12 ms** | **0.06 ms** |

Two risks show up here. Planning the disconnected patterns of A together, as one clause with a comma is today, took 29 ms for the first shape: slower than the steps. And C is three times slower when it starts from the wrong label.

## Design
1. **A: the run ends before a `MATCH` with a disconnected pattern of several hops.** That clause is then planned from the rows before it, as after a `WITH *`. This is what the optimizer column of A measured. No new operator, and each clause keeps its own relationship uniqueness.
2. **B: the run ends before a `MATCH` that names a relationship again.** The relationship is then one of the input row, the same case as one bound by an earlier clause (`RELATIONSHIP_BOUND_BEFORE`), and one new operator serves both. It takes the relationship from the row, checks its type, direction, property map and `WHERE`, and binds or checks the two end nodes and their labels. It reads no adjacency list. A null relationship matches nothing.
3. **B, inside one clause:** a relationship named twice in one clause can never match, so the plan is the one for no rows, which exists.
4. **C: one label finds the node, the others are a filter.** The plan keeps the label with the fewest nodes, or the one with a usable index, and turns the others into conditions on the node, as `WHERE n:B` is today. The same goes for labels that come together from two clauses, `(a:A) ... (a:B)`, and for `(a:A|B)` met again as `(a:C)`, which the optimizer declines today.

## Stays on the steps
- A path or a variable-length relationship an earlier clause bound.
- Disconnected patterns of one clause with a filter inside a relationship (`DISCONNECTED_INLINE_RELATIONSHIP_PREDICATE`, 13 statements).
- `CREATE` and `MERGE` with several labels are not touched: only `MATCH` is.

## Main risks
- **Rows that change with the cut of a run:** a `WHERE` that reads a name only a later clause binds, `LIMIT`, and statements that write, where the next clause must not see what the row before it wrote.
- **A relationship walked through a graph view** is not a record. A later clause that names it needs the record, so those hops must not use the view.
- **Self-loops and undirected patterns in B:** `(a)-[r]-(b)` with `r` bound gives two rows, or one for a self-loop.
- **Labels in C:** a node with a third label, subtypes, a label that does not exist, and the same label written twice.
- **Counts:** `count(*)` over these shapes has fast paths of its own. They must still be used where they are today.
- **Row order** without `ORDER BY` may change.

## Commits, one PR
1. This plan.
2. Tests on today's code: rows on both paths for each shape, with the cases above, and the benchmark. Tests that use one of these shapes to stay on the steps move to `LegacySteps`.
3. Part A. `DISCONNECTED_MULTI_HOP` is deleted.
4. Part B. `REPEATED_RELATIONSHIP_VARIABLE` and `UNSATISFIABLE_REPEATED_RELATIONSHIP` are deleted, `RELATIONSHIP_BOUND_BEFORE` keeps paths and variable-length relationships.
5. Part C. `LABEL_CONJUNCTION` and the decline `UNREPRESENTABLE_LABEL_SET` are deleted.
6. Design doc: "Done in step 4c".

If one part turns out not to be safe or no slower, it keeps its route and the others go ahead.

## Checks
- **Suites:** engine unit tests, TCK, `census`, `integration`, Gremlin, GraphQL and Bolt, on the final commit.
- **Shadow census** and **random statements** with these shapes, compared on both paths.
- **Benchmark** before and after, 4 alternating pairs. It includes joins between separate patterns, by an index and without one: the shape the benchmark of step 4b missed. A shape more than 5% slower is fixed, or listed in the PR.
- **Each part undone once** to prove that a test catches it, then one independent review of the branch **before** the PR is opened.
