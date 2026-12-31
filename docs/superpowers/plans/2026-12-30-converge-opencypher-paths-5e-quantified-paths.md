# Converge the openCypher paths, step 5e: quantified path patterns

**Goal:** a `MATCH` with a quantified group is planned by the optimizer: right rows, and no slower. Item 9 (Tier 3) of `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`. Base: `main` with #16369.

| Shape | Example | Route today |
|---|---|---|
| Group with names | `MATCH (a:A)((m)-[r:R]->(n)){1,3}(b:A {id: 5}) RETURN a, r` | `QUANTIFIED_PATH` |
| Group of several hops | `MATCH (a)((m)-[:R]->(n)-[:T]->(o))+(b)` | the same |
| Group with a condition | `MATCH (a)((m)-[r:R]->(n) WHERE r.w > 1){2}(b)` | the same |

A group of one nameless hop with no condition, `(a)(()-[:R]->())+(b)`, is already read as `-[:R*]->` by the parser and planned.

## What was measured
A prototype of the change below, against the steps in the same build.

**Rows and graph:** 1,448 statements (17 groups, 4 quantifiers, 22 patterns and tails, with `OPTIONAL MATCH`, subqueries, named paths, `ACYCLIC` and a write) on three random graphs. No difference.

**Conditions that read another part of the pattern:** 404 more statements on the same three graphs, each compared with the same condition written outside the group (`all(i IN range(0, size(r) - 1) WHERE r[i].w = b.x)`).
- Prototype: no difference.
- **The steps answer about 100 of the 404 wrong on `main` today.** `(a)((m)-[r]->(n {x: b.x})){1,2}(b)` loses its rows, because `b` is not known while the group is walked. Only the `WHERE` of the whole group was fixed for this (#10559), not a property map or a `WHERE` on one node or relationship. This step fixes it, and the PR says so.

**Tests:** TCK 3,897, 0 failed. In about 25,000 openCypher and related tests, 2 failures check the old plan text and are to be updated. The other 3 come from running the classes outside Maven, and fail without the change too.

**Time** in ms, best of repeated runs. 20,000 `A` nodes with 60,000 `R`, 2,000 `B` nodes with 20,000 `T`. The limit was 4 s.

| Statement | Steps | Prototype |
|---|---|---|
| `(a:A {id: 5})((m)-[r:R]->(n)){1,3}(b)` | 0.04 | 0.02 |
| `(a:A)((m)-[r:R]->(n)){1,3}(b:A {id: 5})` | 533 | 0.08 |
| the same with a named path | 593 | 0.09 |
| `(a:A)((m)-[r:R]->(n)){1,3}(b)-[:T]->(c:B {id: 5})` | 1,529 | 0.29 |
| `ACYCLIC (a:A)((m)-[r:R]->(n)){1,4}(b:A {id: 5})` | over 4,000 | 0.45 |
| 10 rows, `(a:A)((m)-[r:R]->(n)){1,3}(b:A {id: k})` | over 4,000 | 0.39 |
| 1,000 rows, `(a:A {id: k})((m)-[r:R]->(n)){1,3}(b)` | 38.7 | 37.7 |
| `(a:A)((m)-[r:R]->(n) WHERE r.w > 4){1,3}(b:A)`, count | 253 | 259 |
| `(a:A {id: 5})((m)-[r:R]->(n)){1,12}(b:B) LIMIT 5` | 826 | **1,030** |
| `(a:A)((m)-[r:R {w: a.w0}]->(n)){1,10}(b:A {id: 5})` | 184 | **326** |
| `(a:A)((m)-[r:R {w: a.w0}]->(n))+(b:A {id: 5})` | 49 | **over 4,000** |

The last three are slower in the prototype, for two reasons. Points 3 and 4 of the change are there for them, and are **not prototyped yet**.

## The change
1. **One search, two callers.** The search inside `QuantifiedPathStep` moves to its own class. A new operator, `QuantifiedExpand`, and the step both call it.
2. **Walked from either end.** From the right end, the group is walked with its nodes and directions reversed, and the lists and the path are turned round on the row. The optimizer picks the end, as it does for `-[:R*]->`.
3. **Labels of the far end** are checked inside the search, before a row is built. The prototype checks them above it, which explains the `{1,12}` line.
4. **A condition that reads a name not bound yet** is taken out of the walk and judged on the finished row, one repetition at a time.
   - The walk then loses that pruning. So a group with no upper bound is never walked from an end that postpones a condition when the other end does not. With a bound, the cheaper of the two by estimate is taken, both counted.
   - A condition that reads only bound names stays in the walk, as today.
5. **Cost** comes from the relationship types inside the group. Without them the group counts as untyped, and the plan never started from the right end: 735 ms instead of 0.08.
6. **Names of the group** are known to the planner as names of the pattern: a filter that reads `size(r)` waits for the group, and a relationship the group walked is not walked again by another hop of the same `MATCH`.
7. **Gate:** `QUANTIFIED_PATH` goes away.

## What changed while it was built
- **The steps are fixed too**, not only the plans: both sort the conditions with the same class. Besides the other end, a condition could not read a later name of its own repetition (`-[r:R {w: n.w}]->(n)`), nor could a name be written twice in a group. Both are fixed.
- **Point 4, no upper bound:** when the walk would lose a condition from the end that is bound, the other end is found on its own and crossed with it, in both directions.
- **Point 4, with a bound:** when a walk goes on without some of its conditions, the plans that start from the other nodes of the pattern are built too, and the cheapest is taken.
- **A condition that reads a part no node joins to the group** (`MATCH (c)-[q:Q]->(d), (a)((m)-[r:R]->(n) WHERE r.w < q.w)+(b)`), found in review: the parts are joined one after the other, the one that is read first, so the condition prunes the walk. The same when the group starts from a node of an earlier clause, when it reads a named path (bound before the group then), and on the steps. `count(*)` no longer multiplies such parts as if they were independent, which answered 0.
- **A name used by two groups** of a run keeps the run on the steps (new route `GROUP_NAME_BOUND_TWICE`), found by the review.
- **`(()-[:R {w: b.x}]->())+`** was read as `-[:R*]->` too, contrary to what the table says, and lost its rows. It is a group now.
- **Commits:** the search and the operator come with one test class for both paths, so the tests go in with the operator.

The last three lines of the table, on the final code: 184 ms for `{1,12} LIMIT 5` (steps 185), 39 ms for `{w: a.w0}` with `{1,10}` (steps 43), and 39 ms for `+` (steps 45), measured in one session.

## Main risks
- **Postponed conditions** (point 4) can make a search explode. Each shape of the table is a benchmark, and the `+` line must not be slower than the steps.
- **Changed answers.** Where the steps lose rows today, users get more rows. Tests pin each case against the condition written outside the group.
- **A relationship used twice** between a group and the hops around it, walked from either end. Tests cover named and nameless relationships, undirected hops, self-loops and parallel edges.
- **Memory:** the heap limit, the timeout and the release of a search stopped by `LIMIT` stay in the shared class. Tested on the operator too.
- **An optimizer failure** on these statements now reaches the user, as for every moved shape.

## Left as it is
- **`QuantifiedPathStep` is not deleted here**, against what the design says. A statement kept on the steps for another reason, such as `linenumber()` or `shortestPath`, can hold a group too. It goes in the last step with the others.
- Count shortcuts do not take a group. Graph Analytical Views are not used for one, by the steps either.

## Commits, one PR
1. This plan.
2. Tests on today's code, on both paths, and the benchmark. The wrong answers of the steps are written as the right ones and enabled in commit 4.
3. The search in its own class. No change of behaviour.
4. The operator, postponed conditions, cost, and the gate.
5. Design doc: "Done in step 5e", and `LINE_OF_A_CSV` added to the list of step 5g.

One small test from the review of #16369 goes in too: a label that changes from one line of the CSV to the next. The behaviour is right already.

## Checks
- All engine test classes, TCK, `census`, `integration`, Gremlin, GraphQL and Bolt, on the final commit.
- **Shadow census** and **random statements** with groups: rows and graph compared on both paths, and with the outside spelling where the steps are wrong.
- **Benchmark** before and after, 4 alternating pairs. A shape more than 5% slower is fixed, or listed in the PR.
- **Each part undone once** to prove that a test catches it, then one independent review before the PR is opened. The merge waits for CI and for CodeRabbit, its last comment included.

## After this, in Tier 3
- 5f: `shortestPath` and `allShortestPaths`.
- 5g: the routes no other step takes.
