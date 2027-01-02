# Converge the two openCypher execution paths (#15593)

Phase 4 of the engine architecture plan (#15594). Parent issue: #15593.

## Why

An openCypher `MATCH` runs on one of two paths:

- **The optimizer path**: `CypherOptimizer` builds a `PhysicalPlan` of operators (`executor/operators/`).
- **The legacy path**: `MatchStepBuilder` chains steps (`executor/steps/`).

A change to how a pattern is matched therefore often has to be made twice, and a fix made on one path leaves the other wrong. The plan (#15594) exists to cut regressions. This phase removes the second copy of the matching code, one query shape at a time, without changing what any query returns.

## How the two paths meet today

- **The gate.** `CypherExecutionPlanner.shouldUseOptimizer()` decides which path runs a statement's `MATCH` clauses. It has 22 ways of answering "legacy".
- **Second refusals.**
  - When the gate accepts, `optimize()` can still return `null` (no plan). The legacy path then runs the statement silently.
  - `CypherExecutionPlan.canUseOptimizedPhysicalPlan()` refuses a few more statements: UNWIND, WITH or a write before the first `MATCH`, and any subquery.
- **The seam.** The optimizer plans only the `MATCH` clauses with their `WHERE`.
  - `CypherStepBuilder.buildExecutionStepsWithOptimizer` wraps the whole operator tree in one `OptimizedMatchStep`, which runs every `MATCH` first.
  - Then it chains the same clause steps the legacy path uses: projection, aggregation, `ORDER BY`, `SKIP`/`LIMIT`, writes, `UNWIND`, `LOAD CSV`.
  - So only pattern matching is duplicated. The clause steps are shared.
- **No equivalence check exists.** No test runs one query through both paths and compares the rows, and nothing can force the legacy path. A test can force it by overriding `CypherExecutionPlanner.optimize()` to return `null`, as `OptimizerFailureTest` overrides it to throw.
- **The size of the legacy-only code.**
  - About 4.2k lines of steps serve only shapes the gate rejects: `OptionalMatchStep`, `ShortestPathStep`, `QuantifiedPathStep`, `ExpandPathStep`, `ZeroLengthPathStep`, `UnsatisfiableMatchStep` and `BoundNodeCheckStep`.
  - About 5.7k more lines are the general fallback: `MatchNodeStep`, `MatchRelationshipStep` and `MatchStepBuilder`. Their fixed-length hop logic duplicates `ExpandAll`/`ExpandInto`.

## Which shapes the gate sends to the legacy path

Measured on 2026-12-19 by counting, per query, the gate branch that answered. The run covered the engine openCypher tests (17,295 tests) and the openCypher TCK (3,897 scenarios), on `main` at `037c72f631`. Engine-test counts are inflated by tests that run one query thousands of times, so read them as an order, not a share.

| Reason (gate line at `037c72f631`) | Engine tests | TCK |
|---|---|---|
| No `MATCH` at all (167) | 482,738 | 3,322 |
| Unlabelled node where an anchor is needed, e.g. `MATCH (n)`, `MATCH ()-[r]->()` (324) | 145,041 | 545 |
| `MATCH` after `WITH`/`UNWIND` (378) | 32,383 | 27 |
| Properties or `WHERE` on a fixed-length relationship, e.g. `-[:KNOWS {since: 2020}]->` (307) | 26,388 | 3 |
| Gate accepts, `optimize()` returns no plan, mostly unlabelled multi-hop patterns (`OPTIMIZE_NULL`) | 14,887 | 122 |
| `CALL` / `FOREACH` (383) | 4,061 | 0 |
| `OPTIONAL MATCH` (265) | 3,398 | 69 |
| Write before a row source (376) | 434 | 14 |
| Multi-label conjunction `(n:A:B)` (339) | 361 | 2 |
| Path variable on anything but one variable-length hop (287) | 224 | 65 |
| `shortestPath` / `allShortestPaths` (279) | 227 | 0 |
| Quantified path pattern (303) | 167 | 0 |
| Disconnected multi-hop patterns across `MATCH` clauses (211) | 138 | 8 |
| Inline node `WHERE` or dynamic labels (315) | 76 | 0 |
| Repeated relationship variable (259 and 243) | 76 | 12 |
| Others (219, 271, 408) | 43 | 3 |
| **Accepted by the optimizer** | 254,576 | 300 |

A statement with no `MATCH` is not duplication: it runs only the shared clause steps. It is out of scope.

**Not counted by this census:** plans that are built without the gate and always run the legacy `MATCH` code.
- The bodies of `CALL { }` (`SubqueryStep`) and of `EXISTS { }`, `COUNT { }`, `COLLECT { }` (`CorrelatedSubqueryRunner`).
- Seeded `UNION` branches, and `executeWithSeedRow`, which always builds with `buildExecutionStepsWithOrder`.
- The folded count plan and the disconnected count parts.

They are in scope (decided). Step 0's census counts them.

**Also not counted:** the "no plan" exits inside `CypherOptimizer.optimize()`. There are about 46 `return null`s, and only their total is in the table above. Step 0's census counts them per exit.

## Goals

- Every shape that has a `MATCH` runs on the optimizer path. The gate's rejection branches go away one by one.
- Each legacy step is deleted in the same PR that moves its last shape to the optimizer.
- A both-paths equivalence harness proves every move, and measures the optimizer's reliability on our own tests and the TCK. That measurement is what #15593 was waiting for from a release.

## Non-goals

- No change in the rows a query returns. The other observable changes are listed under Constraints.
- No new Cypher features, and no change to the clause steps after `MATCH`.
- Statements with no `MATCH` are out of scope.
- No cost-model work beyond what a moved shape needs to plan as well as the legacy path did.

## Anti-goals: these would make the phase a failure

- A move that changes the rows of a query, or makes a common query slower.
- New optimizer operators built beside the legacy steps while the gate keeps routing to the steps. The old copy has to go in the same PR.
- An optimizer operator that wraps a legacy step and calls it "converged". That is approach 2 below, which was rejected.

## Constraints

These are the rules of #15594, restated for this phase.
- **One issue, one PR, one shape.** A bug found on the way gets its own issue.
- **Pin tests first.** They must pass on the legacy path before the move, and on both paths after it.
- **Rows must match.** Rows are compared as a multiset when the query has no `ORDER BY`, and in order when it has one. Cypher promises no order without `ORDER BY`, so a move may change that order (decided, see Calls). `EXPLAIN` and `PROFILE` output change by design.
- **Performance.** No regression in the nightly performance run, and no new allocation on the query hot path for shapes that do not use the new operator. A move can make a shape slower as well as faster, so each move runs the openCypher benchmarks before and after, twice each.
- **Rolling upgrades are unaffected.** Query plans are local to a node, and nothing here touches the wire or the Raft log.

## Approaches considered

1. **One shape at a time, most common first, legacy steps deleted as their last shape moves (chosen).** Every step is small, proven by the harness, and attributable in the nightly. It is the slowest of the three.
2. **The optimizer as the only entry, with an adapter operator that runs a legacy step for shapes it cannot plan.** Routing converges fast, but the duplicated matching code stays, and that duplication is the cost this phase exists to remove. Rejected.
3. **Retire the optimizer and keep the legacy path.** It gives up the optimizer's performance and breaks the "no slower" rule. Rejected.

## The work, in order

Each item is one issue and one PR, opened as a sub-issue of #15593. The order follows the census, and the builder may reorder within a tier if a dependency demands it.

**Step 0: the equivalence harness.** Test code, with one test-only hook in the planner.
- It runs a query once on the legacy path, by forcing `optimize()` to return no plan, and once on the optimizer path, then compares the rows.
- **A per-test form** for pin tests: `assertBothPathsAgree(db, query, params)`.
- **A corpus form**, a "shadow" mode enabled by a system property in test runs only:
  - every statement the gate accepts is also run on the legacy path;
  - read-only statements only (writes are skipped and counted);
  - a mismatch is recorded with the query text;
  - a report lists mismatches and failures per shape.
- The census of this document, extended to count the plans built without the gate (subquery bodies, seeded branches, count plans) and each "no plan" exit of `optimize()` on its own, is part of the harness and is re-run after each tier.
- Run over the engine openCypher tests and the TCK. Mismatches found on shapes the optimizer already serves are bugs, filed one issue each, and they block the move of their shape.

**Tier 1: the shapes that dominate the census.**
1. Unlabelled anchors (line 324), which need an all-nodes scan anchor (or an edge-type scan) in the optimizer, and the label-scan decline of #11904 (#15730).

   The other no-plan exits (`OPTIMIZE_NULL`) are mostly label alternatives, `(a)-->(b:A|B)`, away from the anchor. They are not unlabelled patterns and have their own item (#15731). **Done in #15731:** the expansion operators test every alternative of the node they reach, and the only no-plan exit left is `UNREPRESENTABLE_LABEL_SET` (Tier 2). With #15730 this completes Tier 1 item 1.
2. **A `MATCH` that receives input rows.** This covers:
   - `MATCH` after `WITH`/`UNWIND` (line 378), plus the `canUseOptimizedPhysicalPlan` refusals of UNWIND/WITH before `MATCH`;
   - the bodies of `CALL { }`, `EXISTS { }`, `COUNT { }` and `COLLECT { }`;
   - seeded `UNION` branches, and `executeWithSeedRow`.

   **Done in #15769 (step 3a):** in a statement that only reads, a run of `MATCH` clauses that is not `OPTIONAL` and whose every connected part holds a node the input rows bind (`MATCH (a:A) WITH a MATCH (a)-[:R]->(b)`) runs on the optimizer, planned once per statement by an `InputRows` leaf that streams the rows of the clause before. Still on the steps: a `MATCH` with a part that binds no node of the input (`UNWIND $rows AS r MATCH (n:T {id: r.id})`, step 3b), `OPTIONAL MATCH`, statements that write, subquery bodies, a pattern that names a relationship an earlier clause bound, and whatever `legacyRoute()` refuses for the pattern itself.

   **Done in #15778 (step 3b):** in a statement that only reads, a `MATCH` after another clause with a part of its pattern that holds no node the input rows bind (`UNWIND $rows AS r MATCH (n:T {id: r.id})`, `LOAD CSV ... AS row MATCH (n:T) WHERE n.id = row.id`, `WITH x MATCH (n:T {k: x})`, `WITH a MATCH (n:T)`), and a segment with no bound node at all, runs on the optimizer. Each such part gets one entry node joined onto the rows of the `InputRows` leaf by `IndexNestedLoopJoin` (an index takes a key read from the row), `MultiTypeIndexNestedLoopJoin`, `IdNestedLoopJoin` (a record id read from the row), `ValueHashJoin` or `CartesianProduct`, chosen by `DisconnectedPatternJoinPlanner`; the join keeps the input order, never builds on the input side, and a join over a large right side re-executes it past the buffer budget instead of failing. Still on the steps: statements that write, the bodies of subqueries, `OPTIONAL MATCH`, a segment preceded by a clause that is not a row source (anything but `MATCH`, `WITH`, `UNWIND` or `LOAD CSV`, such as `CALL` or `FOREACH`: `CALL_OR_FOREACH`), a pattern that names a relationship or a path an earlier clause bound (`RELATIONSHIP_BOUND_BEFORE`), a range or `STARTS WITH` bound read from the input row on a property an ordered index covers (`RANGE_FROM_THE_INPUT_ROW`, a named route), and whatever `legacyRoute()` refuses for the pattern itself.

   **Done in #15799 (step 3c):** the segments of steps 3a and 3b run on the optimizer in a statement that writes too: `UNWIND $rows AS r MATCH (n:T {id: r.id}) SET n.x = r.x`, the same with `CREATE`, `MERGE`, `REMOVE` or `DELETE`, and a write after a row source (`MATCH (a:A) WITH a SET a.x = 1`, `WRITE_AFTER_ROW_SOURCE`, moved here from item 7). The read/write barriers are decided from the clauses, so a segment gets the ones its steps had. At first no hop of a segment read a graph analytical view in such a statement, out of caution, which cost time where the steps read one: a one-hop walk from 5,000 nodes with an aggregation before the `SET` took 42 ms instead of 23.

   When such a segment has no more rows, it reads what its operators left of the input rows to the end, so that an error of one of them refuses the statement as on the steps, also where a join found its other side empty or a `WHERE` is always false. Two errors still differ from the steps. An expression inside the pattern or the `WHERE` of the segment is evaluated only for the pairs a join makes, so its error can be missed (`UNWIND [1, 2] AS k MATCH (m:N {id: 1 / (k - 1)}) WITH count(*) AS c CREATE (:Log {id: c})` with no node `N`), or raised where the steps never got to it. And a `LIMIT` reached before the failing row ends the statement without the error, which the steps may meet in the batch of rows they read ahead.

   The shadow census compares statements that write as well, each path in a transaction that is rolled back. Run with `main` (b7169f322a) merged into the branch: 6020 seen, 2415 compared (2116 agree, 299 refused by both paths), 0 differ, 3605 skipped, mostly because the transaction of the test already held changes.

   **Done in #15961:** those segments read a view under the rules of a statement that only reads: the view is ready, covers every type of the walk, the user may read all it holds, and the transaction holds no changes when the statement is planned. The view holds the graph from before the statement, which is what a segment reads, since a `MATCH` after a write stays on the steps, and a node read from a view reads what the statement wrote (#15816). Two things had to change for it:
   - the branches of a `UNION` are planned before the first one runs, so a view picked for a later branch does not hold what an earlier one wrote. No branch of a `UNION` reads a view when another branch writes. That was already wrong for a later branch that only reads, and for one the optimizer plans whole: both read the graph from before the statement;
   - a node of a view looks its record up when it is first asked for more than the view holds. A row a `DELETE` hands on loads it, as a later row may delete the node.

   Still on the steps in a statement that writes, each under a named route:
   - a segment after a `CREATE`, `MERGE`, `SET`, `REMOVE` or `DELETE` (`MATCH_AFTER_WRITE`);
   - a segment whose rows reach a write in a body, that is a `FOREACH`, a `CALL { }` that writes, or a function that may run a body (`WRITES_IN_A_BODY`): what the steps answer there depends on their pull batches of 100 rows;
   - a statement with several `MERGE`, or a `MERGE` and a `DELETE`, behind its leading `MATCH` clauses, `MATCH (a:A) MERGE (:B {id: a.id}) MERGE (:C {id: a.id})` (`SEVERAL_MERGES_OR_MERGE_WITH_DELETE`): the gate refuses it whole, so it is not planned by its segments;
   - a statement in which a `CALL` or `FOREACH` follows the leading `MATCH` clauses, `MATCH (a:A) CALL db.labels() YIELD label SET a.x = label` (`CALL_OR_FOREACH`), refused whole in the same way;
   - what step 3b leaves there: a segment after a `CALL` or `FOREACH` (`CALL_OR_FOREACH` too), `RELATIONSHIP_BOUND_BEFORE`, `RANGE_FROM_THE_INPUT_ROW`, `OPTIONAL MATCH` (until step 4a), the bodies of subqueries, and whatever `legacyRoute()` refuses for the pattern itself.

   **Done in #15960:** a segment whose nodes or relationships a `DELETE` behind a later `WITH` removes (`UNWIND $rows AS r MATCH (n:T {id: r.id}) WITH n DELETE n`) runs on the optimizer too. #15799 kept it on the steps under a route of its own, `DELETE_BEHIND_A_WITH`, out of caution: since #15817 such a `DELETE` waits for the rows after it, and where it waits is decided from the clauses, not from the path that reads the segment. The route is gone. The comparison of the two paths found one difference, which the forms without a `WITH` had since they moved: a relationship between two nodes bound before it was handed over unread (`ExpandInto`), so `DETACH DELETE endNode(r)` failed on the second row that held it. In a statement that writes the hop loads the relationship it binds to a name, as `ExpandAll` does.

   **Done in step 3d:** the runs of `MATCH` clauses in the body of a `CALL { }`, `EXISTS { }`, `COUNT { }` or `COLLECT { }`, of the branches of a `UNION` in it and of a body nested in it, run on the optimizer in a statement that only reads. The row the body starts from is the input of its first segment, so a body that is one `MATCH` is planned from an `InputRows` leaf too. `SubqueryBodyPlanner` plans a body when it first runs, for the names its row holds, and keeps the plan in the plan cache of the database under the rules of the plan of a statement. The count push-downs are still tried first. What a body needed that a segment did not:
   - it runs again for every outer row, so a `ValueHashJoin` in it keeps its table for the statement: the first run streams, the second builds the table, as the steps hash a scan from its second pass on. The table holds the keys and, where the record can be read again, record ids, for up to 200,000 rows; it is charged to the heap budget of the query until the query is collected, and is not kept past it. It is not kept when 64 rows or more share fewer than 8 keys;
   - a part of it that reads nothing of the outer row (`MATCH (n:T {v: 7})`) is the right side of a `CartesianProduct`, which keeps its rows in the same way: the second run records them, the later ones read nothing. The steps keep the candidates of such a scan;
   - a body that is one `MATCH` and a `RETURN` of the distinct ends of a walk of any length finds them without listing the paths, as a statement of that form does;
   - a run that streams tests the key on the scanned node before it makes a row of it, and a `WHERE` on a node with a label that only the hash join relates to the row is evaluated after the key, as the steps do;
   - the statement may stop reading a body at any row, so its hops over a view are fused only when the body itself reads every row (an aggregation, an `ORDER BY`).

   Still on the steps: every body in a statement that writes (until step 3e), a body a parallel worker evaluates, and in a body what steps 3a and 3b leave there: `OPTIONAL MATCH` (until step 4a), a segment after a `CALL`, `RELATIONSHIP_BOUND_BEFORE` and `RANGE_FROM_THE_INPUT_ROW`. `GatelessPlan` counts the bodies planned without the gate. The parts of a count over disconnected patterns, which run with a seed row too, keep the steps.

   Not changed: the step chain of a body that reads a scalar of the outer row, not a node (`UNWIND $rows AS x CALL (x) { MATCH (n:N {code: x}) ... }`), is built again for each row, so a lookup with no index reads its label for each row, as before.

   **Done in step 3e:** those bodies run on the optimizer in a statement that writes too, whether the body only reads (`MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) } SET a.x = 1`) or writes itself (`UNWIND $rows AS r CALL (r) { MATCH (n:T {id: r.id}) SET n.x = r.x }`), also in `CALL { } IN TRANSACTIONS`. The physical plan of a body holds no rows, so it is kept for the statement and in the plan cache, and is the same plan as in a statement that only reads. The step chain and its context are new for every outer row, so a run reads what the runs before it wrote, and no join table or scanned rows are kept from one run to the next. An `EXISTS`, `COUNT` or `COLLECT` body is no longer planned for every outer row. What it needed:
   - what the statement writes can end a kept plan. It is made again when the schema changed, when the transaction came to hold changes (no view shows them), or when a view it reads can no longer be used;
   - the batches of `IN TRANSACTIONS` commit, but the whole statement read each view as it was at its first read. A body that starts after a commit of the statement, in a batch or in a clause after the batches, now reads the views as that commit left them. That was wrong on the steps as well, for a `COLLECT` nested in a batch;
   - a body in a branch of a `UNION` next to one that writes is planned with no view (#15961);
   - a hop between two bound nodes in a body that only reads loads the relationship it hands out, as the statement around it may delete one of its nodes on an earlier row.

   Still on the steps: a body a parallel worker evaluates, a `MATCH` after a write in the same body (`MATCH_AFTER_WRITE`), the `MATCH` of the outer statement whose rows reach a body that writes (`WRITES_IN_A_BODY`), and in a body what steps 3a to 3d leave there.

   Not changed: a node a `CALL` body returned is a copy, so a property a later run of the body writes on it may read as it was before (`null` where the statement leaves 1), unless the node came from a view, which looks its record up when it is asked.

   They all need one capability: the optimizer plans a `MATCH` whose variables can be bound by rows from outside, not only the first `MATCH` of a statement. This item is expected to split into several PRs, one per kind of input.
3. Properties and `WHERE` on a fixed-length relationship (line 307). `VarLengthExpand` already handles them, so the fixed-length expand gets the same filter.

   **Done in step 3f:** `ExpandAll` and `ExpandInto` test the property map and the `WHERE` of their relationship, before the far node is loaded unless the `WHERE` reads it. The route `FIXED_LENGTH_RELATIONSHIP_FILTER` is gone. What it needed:
   - a filter reads the names of the input row, its own relationship and, in a `WHERE`, both ends of its hop. A filter that reads another name of the same pattern stays on the steps (`RELATIONSHIP_FILTER_READS_THE_PATTERN`), as the order of the hops is the optimizer's to choose. The gate judges each run of `MATCH` clauses by itself;
   - `EdgeIndexSeek` and `EdgeTypeScan` start from a property map too, also for an anonymous relationship, which gets a name no query can write when a later hop of its clause must not use it again;
   - a seek of an index prefix was left out in a statement that writes. It reads its entries first when the statement writes a column of the index (#15858), so it is allowed now, for a `WHERE` after the pattern too. An untyped hop next to the seek rules it out only when the schema has a unidirectional type;
   - a hop with a filter is never served by a graph view, which holds no relationship properties;
   - the estimates count a tenth of the relationships per entry of a map and half for a `WHERE`;
   - what a range keeps of a node is a guess, so a map in a longer pattern does not start the plan from its relationship when a condition narrows the node the plan would start from, or a `LIMIT` stops the walk early. The steps did not either. A seek of a unique key may always start it.

   One answer changes: the steps read the far node as null in the `WHERE` of a relationship, so `MATCH (a)-[r:R WHERE r.w = b.id]->(b)` found nothing. It now finds the rows, on the steps as well, so that an unrelated clause of the statement does not change the answer.

   A filter that fails (`6 / r.w` on a 0) fails the statement when the plan reads that relationship, and which relationships it reads depends on where it starts. That was already so for the same condition in the `WHERE` clause.

**Tier 2: whole legacy steps.**

4. `OPTIONAL MATCH` (line 265). Deletes `OptionalMatchStep` once the shapes below leave the steps too.

   **Done in step 4a:** an `OPTIONAL MATCH` is a run of its own, planned like any other run and answered by `OptimizedOptionalStep`. The route `OPTIONAL_MATCH` is gone. What it needed:
   - the step feeds the plan its input rows in parts of 16 to 4,096. Each row carries its place in the part under a name no query can write, so a row the plan returns nothing for is found and handed on with nulls, in the order of the input;
   - the matches of a row are reused for the rows after it that hold the same values, up to 10,000 matches, as on the steps;
   - a chain of hops over a graph view is not fused when the `OPTIONAL MATCH` has input rows, as the place of the row is a name from outside the chain;
   - the `WHERE` of the clause is tested once per input row when it reads only that row;
   - the names the planner makes up for anonymous nodes and relationships hold the position of the run in the statement. They used to start again at 0 in each run, so a variable-length hop to an anonymous node took the node of an earlier clause for its own and lost rows. This was wrong before for `MATCH (a)-[:R]->() WITH * MATCH (a)-[:R*1..2]->()`;
   - a filter above a product of two sides is tested on each pair before a row is made of it, as the steps did.

   Still on the steps, with or without `OPTIONAL`: path variables (until step 4b), `RELATIONSHIP_BOUND_BEFORE`, `RANGE_FROM_THE_INPUT_ROW`, `MATCH_AFTER_WRITE`, and whatever else `legacyRoute()` refuses for the pattern. `OptionalMatchStep` answers those.
5. Path variables (line 287). Deletes `ExpandPathStep` and `ZeroLengthPathStep` once the shapes below leave the steps too.

   **Done in step 4b:** the optimizer plans a named path of any number of hops, fixed, of variable length or none. The route `PATH_VARIABLE` is gone. What it needed:
   - the hops run in the order the plan picks, from either end or from the middle. Each binds its relationship, or the part it walked, and the operator `BindPath` puts the path together above them in the order the query wrote;
   - a hop with no name binds what the path is made of under a name no query can write, which `BindPath` takes off the row;
   - the conjuncts of the `WHERE` that read a path are taken out of the filters of the logical plan and tested above `BindPath`, so that no scan, hop or join tries one;
   - the hops of a path are not walked through a graph view, which holds no relationship. A chain of hops over a view beside a path is not fused either, as its rows would lose the path's relationships;
   - a path nothing reads is planned as if it had no name, in a statement that only reads. A single hop of variable length gains from it too: it finds the distinct ends without walking every path;
   - `BindPath` also makes the check of an `ACYCLIC` pattern of several parts, which the parser names for that purpose.
   - a run of `MATCH` clauses ends before the next clause when the `WHERE` of a clause reads a path of the run, when its pattern is `ACYCLIC`, or when the pattern of the next clause reads a path. A path is whole only above every hop of its run, so the next clause would multiply the rows first, and could not seek by the path. The first version did, and took seconds where the steps took 50 ms;
   - the `WHERE` of a variable-length hop that reads anything but its own relationship and the input row keeps the statement on the steps (`RELATIONSHIP_FILTER_READS_THE_PATTERN`). The walk may start from either end and tests it at every hop, when the other end, or a path, is not bound yet. This was wrong before for patterns with no name, which lost rows.
   - a filter that joins a path to a pattern of its clause that shares no node with it keeps the run on the steps (`FILTER_JOINS_ON_A_PATH`), as in `MATCH p = (a)-->(b), (d:B {id: length(p)})`. A plan tests it on every pair of the two, 100 times slower than the steps, which look `d` up for each path. When the next clause makes such a join, the run ends before it, and that clause looks its nodes up by the path.

   Still on the steps, named or not: `shortestPath`, quantified paths, a path or relationship an earlier clause bound (`RELATIONSHIP_BOUND_BEFORE`), and whatever else `legacyRoute()` refuses for the pattern. `ExpandPathStep` and `ZeroLengthPathStep` answer those.
6. Disconnected multi-hop patterns (line 211), repeated relationship variables (lines 243 and 259), multi-label conjunctions (line 339).

   **Done in step 4c:** the optimizer plans the three shapes. The routes `UNSATISFIABLE_REPEATED_RELATIONSHIP`, `REPEATED_RELATIONSHIP_VARIABLE` and `LABEL_CONJUNCTION`, and the "no plan" exit `UNREPRESENTABLE_LABEL_SET`, are gone. What it needed:
   - a run of `MATCH` clauses ends before a clause with a pattern of several nodes that nothing in the run, or in the clauses after it, joins to the run. That clause is planned from the rows of the run and joined onto them, by an index where the filter allows it, as step 3b does for a `MATCH` after another clause;
   - a run ends too before a clause that names one of its relationships again. The new operator `BoundRelationship` matches the hop by the relationship the row holds: it tests the type, the direction, the ends and the filter, and reads no edge list. It answers a relationship bound by an earlier clause of any kind as well;
   - a clause that names one relationship in two of its patterns cannot match, and is planned to no row;
   - a node with several labels is found by the types that carry all of them, `(n:A:B)` by `A~B` and by `A~B~C` beside it, or by one label with the others as a filter, whichever an index answers or has the fewest nodes. When no type carries them all the pattern is planned to no row. A new type drops the cached plans. Where the schema does not tell the types, it is found by one label: a node a relationship can reach in a linked database, and a branch of a `UNION` next to one that writes, which is planned before the write creates a type.
   - an `ORDER BY` with a `LIMIT` on such a node is answered from the order of an index only when the index holds at most three times as many nodes. The index is the one of `A` or of `B`, and where the few nodes that carry both come last in it, the walk passed over all the others first.

   Still on the steps: a path or a variable-length relationship an earlier clause bound (`RELATIONSHIP_BOUND_BEFORE`), and patterns of several hops of the first clause of a run that share no node, when a later clause goes on from them (`DISCONNECTED_MULTI_HOP`), as in `MATCH (a)-->(b), (c)-->(d) MATCH (b)-->(e)`. The first version planned those from an anchor each and joined them last, which took five times as long as the steps.

**Tier 3: the rare and the large.**

7. `CALL`/`FOREACH` interleaved with `MATCH` (line 383), and a `MATCH` after a write (`MATCH_AFTER_WRITE`). The write after a row source (line 376), listed here at first as a write before one, moved with item 2 in #15799. Split in two: step 5a is a `CALL` that only reads, step 5b is everything that writes before the `MATCH`.

   **Done in step 5a:** a statement with a `CALL` or a `FOREACH` is planned by its runs of `MATCH` clauses, and a run before or after a `CALL` that only reads is planned by the optimizer. What it needed:
   - the names a `CALL` leaves on the row are exact: the columns of a `YIELD`, those a procedure declares for a `YIELD *` or for no `YIELD`, and those of a subquery, with a `RETURN *`, a `UNION` and a `REPORT STATUS`. The columns of a function are known only when it runs, so a run after its `YIELD *` stays on the steps (`UNKNOWN_COLUMNS_OF_A_CALL`);
   - what a `CALL` reads of the row is listed: the arguments and the `WHERE` of a procedure, and the names a subquery imports. A relationship none of them reads is not loaded;
   - the gate names a subquery too. It let `MATCH ... CALL { ... }` through, and the executor then dropped the plan of the optimizer and ran the steps (`canUseOptimizedPhysicalPlan`), which the census and the comparison of both paths took for a planned statement. The comparison now fails on a plan the statement does not run on;
   - the `WHERE` of a `SEARCH` is read by the clause as its arguments are.

   Two answers changed. A relationship only the `WHERE` of a `SEARCH` read was taken for an unused one, on both paths, and the search found nothing. And after a `CALL { ... RETURN * }` that hands out a relationship, the steps took its name in a later `MATCH` for a new relationship, and answered too many rows. Both paths now match the one on the row, as they do when the `RETURN` lists it.

   Still on the steps after step 5a: a run after a `FOREACH`, a procedure that may write or a body that writes (`MATCH_AFTER_WRITE`). `CALL_OR_FOREACH` is now only the reason a whole statement is planned by its runs.

   **Done in step 5b:** a run after a write is planned by the optimizer: after a `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE` or `FOREACH`, a procedure that may write, or a subquery that writes, in a body too. `MATCH_AFTER_WRITE` is gone. What it needed:
   - one barrier for the whole run. Where a write can change what any clause of the run reads, every row is written before the run starts. The step builder asked clause by clause, which would have put a barrier inside the run;
   - the run reads its first input row before any operator opens a scan. A join may open its other side first, which was before the write;
   - the nodes, relationships and paths a `CREATE` or a `MERGE` binds count as names of the input row;
   - no Graph Analytical View in a run after a write: a view holds the graph from before the statement. For the same reason the labels of their ends do not prove two hops apart there: the statement may create the first node with both labels;
   - a write of a subtype counts as a write of what the run reads by the name of the supertype. The analyzer compared names only. The steps hid most of that gap, as they look up again for each row, and a hash join does not. A `MERGE` that looks up a supertype still has the gap, on both paths.

   Two answers changed. With a node that gets its second label in the statement, as in `CREATE (:A:N)-[:S]->(:M) WITH 1 AS o MATCH (x:A)-[:S]->(y)<-[:S]-(z:N)`, the steps used one relationship for both hops the first time the statement ran. The optimizer does not. And where the row holds a node the statement deleted, and the pattern of the later `MATCH` finds nothing from it, the steps could fail with a `DeletedEntityException` as they read a property of the node first. The optimizer answers no row.

   Still on the steps: a run after a `CALL { } IN TRANSACTIONS` that writes (`MATCH_AFTER_COMMITTED_BATCHES`), as each batch commits before the run reads for its rows.

   **Done in step 5c:** a run before a `CALL { }` or a `FOREACH` that writes is planned by the optimizer, and so are the runs of a statement with several `MERGE`, or a `MERGE` and a `DELETE`. `WRITES_IN_A_BODY` is gone, and `SEVERAL_MERGES_OR_MERGE_WITH_DELETE` is now only the reason a whole statement is planned by its runs. The step builder already weighed what a body writes against what is read before it, so a planned run gets the barriers its steps had.

   A run of a statement that calls a user-defined function, in any clause, keeps the steps (`FUNCTION_THAT_MAY_WRITE`). A plan calls a function that reads no variable of the row once for all the rows, and may read for later rows before the function ran for them, or after it changed them: `UNWIND range(1, 100) AS k MATCH (a:A) WHERE a.id = k AND a.x > 0 RETURN count(my.hide(k + 1))` counted 50 where the steps, which read a batch of 100 rows ahead, count 100. A barrier in front of the run makes that right, but it holds every input row, so a bulk load that cleans its key with a function (`WITH my.clean(row.id) AS k MATCH (:A {id: k})`) failed past the 1,048,576 rows a barrier may hold. Planning these runs needs to know what a function does, which its definition does not say for JavaScript and Java.

   This ends item 7. Still on the steps from it: a run after a `CALL { } IN TRANSACTIONS` that writes (`MATCH_AFTER_COMMITTED_BATCHES`), and one of a statement with a user-defined function (`FUNCTION_THAT_MAY_WRITE`).
8. Inline node `WHERE` and dynamic labels (line 315).

   **Done in step 5d:** dynamic labels, and a nameless node with a property map. Inline node `WHERE` was already moved into the clause's `WHERE` when the statement is parsed.

   - A label the parameters or literals tell, `(n:$($label))`, is resolved when the plan is made (`KnownLabels`), so the node is found as if the label were written: by index, range or type scan. The plan cache keeps one plan per set of labels, for a statement and for a subquery body. A plan for a label that names no type is not kept, so made-up names do not fill the cache.
   - A label the row tells, `(n:$(row.label))`, is resolved for each left row by `MultiTypeIndexNestedLoopJoin`, which seeks or walks the types of that label only. Where the rows do not hold what the label reads before the node is reached, the label is a filter.
   - A node whose label another node tells is not what a pattern starts from when it can start elsewhere: finding it first reads, and asks the user for, every type.
   - A value that is no label, `(n:$(5))`, keeps the statement on the steps (`VALUE_THAT_IS_NO_LABEL`), which say so to the first row that reaches it, before they look for a vertex.
   - A label read from the clock, a random value or the line of a `LOAD CSV` (`linenumber()`, `file()`), `(n:$(toString(date())))`, keeps the statement on the steps too (`LABEL_KNOWN_ONLY_AS_IT_RUNS`): the clock of a statement starts when it runs, not when it is planned. The line belongs to the row, though no variable names it. A run of `MATCH` clauses that calls `linenumber()` or `file()` anywhere stays on the steps for the same reason (new route `LINE_OF_A_CSV`, found by the review of #16346): the plan of a run tested such a filter before the row was at hand and lost the rows.
   - Nodes that tell each other's labels are entered by any of them, as no order serves them all.
   - The types of a resolved label are refused as written ones are, whether a row reaches the pattern or not: time-series types, and types the user may not read. The steps refused them only once a row did.
   - `NODE_WHERE_OR_DYNAMIC_LABELS` and `ANONYMOUS_NODE_PROPERTIES` are gone, and so are `NODE_PROPERTIES_PARAMETER` and `RELATIONSHIP_PROPERTIES_PARAMETER`, which nothing could reach: the parser refuses `(n $props)` and `[r $props]` in a `MATCH`.
9. Quantified path patterns (line 303).

   **Done in step 5e:** a group, `(a)((m)-[r:R]->(n) WHERE r.w > 1){1,3}(b)`, is planned as a `QuantifiedExpand`. `QUANTIFIED_PATH` is gone.

   - The search is one class, `QuantifiedPathWalk`, for the operator and the step. It walks from either end, so a group is found from its right end by an index.
   - The conditions of a group are sorted by when the names they read are known (`QuantifiedPathConditions`): while a repetition is matched, at the far end of the walk, or on the finished row, one repetition at a time. The step does the same, which fixes wrong answers: a property map or a `WHERE` inside the group that read the other end, a later part of the pattern, or a later name of its own repetition was judged before that name had a value, and lost rows. A name written twice in the group, `((m)-[r]->(n)-[s]->(m))`, did not have to be one node. A condition that can fail, `10 / n.x > 1`, is not judged before the ones written before it.
   - A name of a group that names something else in the same run too keeps the run on the steps (`GROUP_NAME_BOUND_TWICE`): each group binds it anew, so what reads it depends on the order of the walks.
   - `(()-[:R {w: b.x}]->())+` is a group now. The parser read it as `-[:R*]->`, whose filter still finds no value for a name bound later.
   - A condition judged late does not prune the walk. So a group with no upper bound is not walked from an end that costs it a condition the other end would judge: that other end is found on its own, crossed with the rows, and walked from. With an upper bound, plans from the other nodes are compared by cost.
   - `QuantifiedPathStep` stays, as a thin step over the same search: a statement on the steps for another reason can hold a group too. It goes with the last step.
10. `shortestPath`/`allShortestPaths` (line 279). Deletes `ShortestPathStep`.

   **Done in step 5f:** the search is planned as a `ShortestPathJoin`. `SHORTEST_PATH` is gone.

   - The search is one class, `ShortestPathSearch`, for the operator, the step and the expression `shortestPath(...)`.
   - It joins no pattern to another. Its two ends are nodes like any other, found by the plan, and the search runs on the rows that hold both, always from the left end. So a statement with one is always planned by its runs, whose parts are joined one after the other.
   - A `WHERE` on the path limits the search. What else it reads is bound first, wherever the clause writes it (`ShortestPathOrder`, which the steps ask too). Before, `p = shortestPath(...), (c) WHERE length(p) > c.min` only filtered the one path found, and gave another answer than with `(c)` written first. A `WHERE` of a later clause filters the path that was found.
   - Each search runs as soon as the rows hold its ends and what it waits for, so none is repeated for the ends of a later one. The parts that limit an end come before it. A hop no condition is on, and that leads to no end, comes after the searches, which it would only repeat, and so does a group that reads the path.
   - Two searches that wait for each other run in the order they are written, the first one after the ends of the other that it reads, on both paths.
   - A search whose path or relationship name is bound twice in the run kept the steps, which refuse it (`RELATIONSHIP_BOUND_BEFORE`, gone since 5g).
   - Fixed on both paths: labels, properties and `WHERE` on an end that was bound already were not checked, the variable of a fixed relationship was `null`, and a pattern of more than one relationship is refused as in Neo4j.
   - `ShortestPathStep` stays, as a thin step over the same search, as `QuantifiedPathStep` does. It goes with the last step.
11. The routes the items above left. Split by what they need:
   - step 5g, a filter judged where its names are bound: `RELATIONSHIP_FILTER_READS_THE_PATTERN`, `DISCONNECTED_INLINE_RELATIONSHIP_PREDICATE`, `FILTER_JOINS_ON_A_PATH`, `NAME_BOUND_BY_LATER_CLAUSE`, `GROUP_NAME_BOUND_TWICE`, `RELATIONSHIP_BOUND_BEFORE`, `DISCONNECTED_MULTI_HOP`, `LINE_OF_A_CSV`;
   - step 5h, a plan that runs once for each input row: `RANGE_FROM_THE_INPUT_ROW`, `FUNCTION_THAT_MAY_WRITE`, `MATCH_AFTER_COMMITTED_BATCHES`, `NON_DETERMINISTIC_PREDICATE_ON_A_FREE_PART`;
   - step 5i, a plan made when the first row arrives: `UNKNOWN_COLUMNS_OF_A_CALL`, `VALUE_THAT_IS_NO_LABEL`, `LABEL_KNOWN_ONLY_AS_IT_RUNS`.

   **Done in step 5g:** its eight routes are gone.

   - The filter of a fixed hop that reads another name of the pattern is a condition of its clause (`LogicalPlan.filterOf`): the plan tests it where its names are bound, and may seek by it. A hop with no name gets one the query cannot write.
   - A variable-length hop with such a filter is planned as the group it is the short form of, `(()-[r:R WHERE f]-()){1,3}`, so the rules of 5e decide what the walk tests and what waits. Where the rows bind everything before the walk, it is the plain walk again.
   - A list of relationships the row holds is matched by `VarLengthExpand`, as the steps do. Its filter is asked of each element.
   - A run ends before a clause that binds a name a filter of the run reads as one of its own (the `b` in the body of an `EXISTS`), and before one that binds a name of a group of the run again.
   - Inside one clause, only the last group that binds a name puts it on the row. The relationships of all of them have to differ, which the steps did not check.
   - A part that a filter compares with a named path is joined after the path, which may look its nodes up.
   - A run also ends before a clause that names a list of relationships of the run again, as it did for a single relationship.
   - A part an index finds by a value of the statement is read first when it gives the key of an index on a part written after it, which is sought for each of its rows then. Planned apart, the later part was read whole to be joined.
   - A count over parts that share nothing counts each part on its own. A part whose relationship filter reads another name is planned for it: the steps miss its rows.
   - `linenumber()` and `file()` count as names of the input row (`CypherReferencedVariables`).
   - A relationship variable of a shortest path that is bound already is refused by the plan too, with the error of the steps.

**Last step: delete the gate and the legacy `MATCH` machinery.** This removes `MatchNodeStep`, `MatchRelationshipStep` and `MatchStepBuilder`, and the optimizer-failure fallback to the legacy path goes with them. See "Open" below.

## Calls made by the designer

- **Statements with no `MATCH` are out of scope.** Moving them would move shared code, not remove duplication.
- **Row order without `ORDER BY` may change.** Cypher does not define it, and every move would otherwise have to reproduce the legacy step's iteration order.
- **Shadow mode is test-only**, behind a JVM system property read once, like the strict mode of #15585. It never ships enabled, and it costs one cached boolean per statement.
- **Re-measure after each tier.** The census is re-run after each tier, and the order of the next tier may change with it.
- **How a move is proven.** Each move is one PR with at least two commits:
  - the first adds the optimizer support with both paths still alive, and the harness shows the rows agree;
  - the last deletes the legacy step and the gate branch.

  After the move, the pin tests run on the optimizer path only.
- **"No plan" exits.** The "no plan" exits of `optimize()` are assigned to tiers from Step 0's census. The last step requires that `optimize()` never declines a statement with a `MATCH`.
- **Legacy fast paths.** Before a move deletes anything, it checks for a legacy fast path that serves its shape and ports it to the optimizer first, under the "no slower" rule. The fast paths are:
  - the count push-down (`tryCountPushDown`), `AggregationShortcutPlanner` and `CountEdgesReturnStep`;
  - the legacy seeks and scans: `IndexSeekStep`, `MatchEdgeByIndexStep`, `MatchEdgeByTypeScanStep`, `MatchEdgeByIdStep`, `GAVOneHopScanStep`, `ExpandIntoStep`, `BoundRelationshipEndpointStep`.

  The last step also removes the second legacy builder, `CypherStepBuilder.buildExecutionStepsLegacy`.
- **Benchmarks.** The nightly performance run is the gate. Each PR also runs the openCypher benchmark classes that exercise its shape (`@Tag("benchmark")` under `query/opencypher`), twice before and twice after, the same way the vector split did. A difference within the spread of the before runs is noise. A larger one is investigated before merge.
- **Other matchers are out of scope.** `MERGE`, pattern predicates and pattern comprehensions each match patterns with their own code. A helper they share with a deleted step moves, it is not deleted.

## When the optimizer fails (decided)

A moved shape has no fallback.
- **Moved shapes.** Once a shape moves and its legacy step is deleted, an optimizer failure on that shape is an error returned to the user. Engine tests already run with the optimizer in strict mode.
- **Shapes not moved yet** keep today's behavior: the failure is logged and counted (#15585), and the query runs on the legacy path.
- **The general fallback** (`MatchStepBuilder`, `MatchNodeStep`, `MatchRelationshipStep`) goes in the last step, once no shape routes to it. Before that step lands, the production failure counter of #15585 (`OptimizerFailures`) must read zero over the latest release in the field reports available. Shadow mode never runs in production and gives no such data.

## Left to the builder

- The harness's API and where it lives in the test sources.
- How each shape is represented in the logical plan and the cost model.
- The split of a tier item into more than one PR, when one shape turns out to be several.
