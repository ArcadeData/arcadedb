# Converge the openCypher paths, Step 3b: a `MATCH` that looks up nodes by a value of the input row - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** In a statement that only reads, a `MATCH` with a part of its pattern that holds no node of the input rows, such as `UNWIND $rows AS r MATCH (n:T {id: r.id})`, `LOAD CSV ... AS row MATCH (n:T) WHERE n.id = row.id`, `WITH x MATCH (n:T {k: x})` or `WITH a MATCH (n:T)`, runs on the optimizer path, returns the same rows, and is no slower.

**Architecture:** Each part of the segment's pattern that binds no input node gets one *entry node*, joined onto the rows that come from `InputRows`: by `IndexNestedLoopJoin` when an index takes a key read from the row (one seek per input row), by `ValueHashJoin` when the key has no index and the cost model finds one scan cheaper than a scan per row, by `CartesianProduct` when nothing keys it. The rest of that part expands from its entry node in the same chain as the parts the input binds. The join choice reuses `DisconnectedPatternJoinPlanner`, which already makes it for the parts of a first `MATCH`.

**Tech Stack:** Java 21, JUnit 5, AssertJ, the both-paths harness of #15724.

**Spec:** `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`, Tier 1 item 2 (see "Done in #15769 (step 3a)").

**Issue:** #15778, sub-issue of #15593, milestone 27.1.1. One PR, after #15777 (merged, `102846f0e7`).

## Scope

- **In:** a segment of a read-only statement after another clause, with a part of its pattern that holds no node the input rows bind. Also a segment with no bound node at all.
- **Stays on the steps, for its own issue:** a statement that writes (PR 3, `STATEMENT_WRITES`), subquery bodies (PR 4), `OPTIONAL MATCH`, and whatever `segmentRoute` already refuses for the pattern itself.
- **A named route, never a fallback:** a range or `STARTS WITH` bound read from the input row on a property an ordered index covers keeps the steps under `RANGE_FROM_THE_INPUT_ROW` (Task 2). It is the only shape of this PR that stays.
- Do not extend `NodeIndexSeek` to read keys from the row.

## Facts the design rests on

- **`DisconnectedPatternJoinPlanner` already joins a lone node onto other rows** by `IndexNestedLoopJoin`, `MultiTypeIndexNestedLoopJoin` (node without a label), `ValueHashJoin` or `CartesianProduct`, from the `left = right` conjuncts of the WHERE and the inline maps. Its loop picks the cheapest *pair* first, so it has to be told that the input is the left side.
- **Key values are already safe by construction.** `EquiJoinKey.canonicalValue` maps null and NaN to `NO_MATCH`, and a list, a map, a temporal and a text spelling a RID to `UNHASHABLE` (paired with every row, the WHERE above decides). `IndexNestedLoopJoin` walks the label for a key it cannot seek. Task 0 pins that this gives the rows of the steps.
- **`HASH_JOIN_BUILD_LEFT` would read every input row before the first answer**, which breaks a `LIMIT` after the segment and the input order. It is never chosen over `InputRows`.
- **`CartesianProduct` and `ValueHashJoin` buffer one side in a `RowBuffer`** charged to `QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP`, past which the query fails. The steps hold the candidates of a walk as RIDs without that limit, and give up the scan hash past `SCAN_HASH_MAX_RECORDS`. A join over `InputRows` must not fail where the steps answer.
- **Per-row lookups of `MatchNodeStep`:** index seek by inline map or WHERE equality, prefix of a composite index (`tryFindAndUseIndex*`), IN list (`InListSeek`), range and `STARTS WITH` (`RangeBound`, given up for a cached walk after `MAX_ROW_RANGE_SEEKS_GIVEN_WAY` rows), several types (`MultiTypeNodeLookup`), a record id read from the row (`dynamicIdExpression`), the scan hash (`ScanPropertyHashIndex`), the cached walk (`cachedFullScanCandidates`).
- **Partition pruning needs a literal or a parameter** (`PartitionPruning.prunedBucketName` gives up on an expression), so a key read from the row never prunes on the steps. A constant key on the free part does, and `NodeByLabelScan` prunes the same way when it gets the pattern's properties.
- **A record id read from the row has no operator yet:** `IdSeekValues` only takes values every row shares.
- **A dropped index:** `IndexNestedLoopJoin` throws `StaleIndexException`. A schema change empties the Cypher plan cache (`LocalSchema`).
- **`rowsAfterTheSegmentCanBeCutShort`** already says when a `LIMIT` after the segment can stop the reading: a `DISTINCT` streams, only an aggregation or an `ORDER BY` reads everything.
- **Graph views:** a fused GAV chain drains its input. It is already skipped when the rows can be cut short; records read are pinned on the view path whenever a `LIMIT` follows.

## Global Constraints

- No change in the rows a query returns. Row order without `ORDER BY`, and `EXPLAIN`/`PROFILE` text, may change, except that input order is kept wherever the steps keep it.
- A moved shape has no fallback: an optimizer failure on it is an error for the user.
- No operator wraps a legacy step. Code the steps need too is shared through a helper, never copied.
- A segment is planned once per statement, never per input row. Rows stream: a `LIMIT` after the segment stops the reading of the input.
- A statement whose segments all hold a bound node in every part pays nothing new, at planning or per row.
- Existing tests that assert rows, permissions or records read pass **unmodified**. Only an assertion on plan text, or on which path or route ran, may be rewritten. Each one changed is listed in the PR.
- One issue, one PR. A bug found on the way gets its own issue.
- CLAUDE.md style: `final` on parameters and locals, no braces on single statements, imports, AssertJ, `@Tag("benchmark")` on the benchmark, never a raw wall-clock assertion (`StallAwareStopwatch` if a time bound is ever needed).
- Public text (PR, commits, Javadoc) describes behaviour only. A permission test is phrased as "a user without read permission on the type gets the same rows as on the steps".

## Review Focus

1. **A large free part joined onto few input rows.** `WITH 1 AS x MATCH (n:T) RETURN count(n)` with `T` larger than the join buffer budget answers, as on the steps. Pinned in Task 1 (`aLargeTypeJoinedOntoFewRowsStillAnswers`).
2. **Relationships of one `MATCH` stay distinct across the join**: `WITH a MATCH (a)-[r:R]->(b), (c:A {id: x})-[s:R]->(d)` never binds `r` and `s` to one relationship. Pinned in Task 1 (`relationshipsOfOneMatchStayDistinctAcrossTheJoin`).
3. **A free part keyed by another free part**: `WITH x MATCH (a:T {id: x}), (b:T {id: a.ref})` seeks `b` from `a`, it is not crossed. Pinned in Task 1 (`aFreePartIsSoughtFromAnotherOne`).
4. **Keys of several kinds in one execution**: `UNWIND [1, '1', 1.0, null, [1], {id: 1}, 2] AS k MATCH (n:T {id: k})` returns the rows of the steps, and the rows after an odd key are still sought. Pinned in Task 0 (`keysOfSeveralKindsInOneExecution`).
5. **One cached plan, one row and many rows**: the same text run with 1 and with 10,000 input rows is planned once, and the 1-row run reads no more than one seek's records. Pinned in Task 2 (`oneCachedPlanServesOneRowAndManyRows`).

---

### Task 0: Row pins, the census baseline and the benchmark, before any production change

**Files:**
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/CypherMatchLookupByRowValueTest.java`
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/CypherMatchLookupByRowValueBenchmark.java` (`@Tag("benchmark")`)

**Interfaces:**
- Produces: the fixture the later tasks extend, and `Pin`, `assertPin`, `rows(String)`, `explain(String)`, `readRecords()` in the style of `CypherMatchFromBoundNodeTest`.

- [ ] **Step 1: Write the fixture.** Types: `T` (`id INTEGER` unique LSM index, `name STRING`, `ref INTEGER`), `U` without index, `C` with a composite index on `(k1, k2)`, `S` with `code STRING` indexed, `P` partitioned on `tenant` without index, `Q` with `id` indexed (for a label disjunction `T|Q`), `A` and `R` for hops, a vertex of each without the key property.
- [ ] **Step 2: Write the row pins** with literal rows, each one asserted with `assertPin` and `BothPaths.assertBothPathsAgree`:
  - the three shapes of the issue, and `WITH a MATCH (n:T)` (no key), `WITH 5 AS x MATCH (n:T {k: x})`;
  - inline map, WHERE equality, both sides written either way round, a key through a function (`{id: toInteger(row.id)}`), a composite key and its prefix, a key plus a constant (`{k1: r.a, k2: 1}`);
  - IN list from the row (`WHERE n.id IN r.ids`), range and `STARTS WITH` from the row, a disjunction that is no key (`WHERE n.id = r.id OR n.name = r.name`);
  - a node without label (`MATCH (n {id: r.id})`), a label disjunction (`(n:T|Q {id: r.id})`), a record id from the row (`WHERE id(n) = r.rid`, `elementId(n) = r.eid`);
  - a free part that is a relationship component (`UNWIND $ids AS k MATCH (a:A {id: k})-[:R]->(b)`), a bound part and a free part in one `MATCH`, two free parts, a free part keyed by another (Review Focus 3), three segments;
  - `keysOfSeveralKindsInOneExecution` (Review Focus 4), and on their own: a null key, a list key, a map key, a number against the `STRING` property and a text against the `INTEGER` one (no row lost or added);
  - duplicate keys (`UNWIND [1, 1] AS k`), no input rows (`UNWIND [] AS k`), a key matching no node;
  - `LOAD CSV WITH HEADERS` from a file of the test (setup copied from `OpenCypherLoadCSVTest`), whose values are texts against the `INTEGER` key;
  - a constant key on `P` (`WITH x MATCH (n:P {tenant: 'a'})`), which prunes.
- [ ] **Step 3: Write the order and reading pins:** `inputOrderIsKept` (`UNWIND [3, 1, 2] AS k MATCH (n:T {id: k}) RETURN n.id`, `containsExactly("3", "1", "2")`, and the same without index on `U`); `aLimitAfterTheMatchStopsReadingTheInput` (10,000 `T`, `UNWIND range(1, 10000) AS k MATCH (n:T {id: k}) RETURN n.id LIMIT 1`, records read at most a few seeks' worth, and the same with `LOAD CSV`).
- [ ] **Step 4: Write the schema and permission pins:** `anIndexAddedAfterThePlanIsCached` and `anIndexDroppedAfterThePlanIsCached` (run, change the index, run again, same rows); `aUserWithoutReadPermissionOnTheTypeGetsTheSameRowsAsOnTheSteps` (setup copied from `CypherIndexSeekAclTest`, compare the outcome of both paths, error included).
- [ ] **Step 5: Write the view pins** (`throughAViewTheRowsAreTheSame`, `aLimitAfterTheMatchStopsTheReadingThroughAView`): a free relationship component of two hops under `CREATE GRAPH ANALYTICAL VIEW`, rows, and records read under `LIMIT 1` as in `CypherMatchFromBoundNodeTest.fiveThousandTwoHopChainsUnderAView`.
- [ ] **Step 6: Run them.** `mvn -o -pl engine -am test -Dtest=CypherMatchLookupByRowValueTest -Dsurefire.failIfNoSpecifiedTests=false`. Expected: PASS on the current code (both paths are the steps today).
- [ ] **Step 7: Record the census baseline.** Run the shadow suite as #15777 did, on this commit, and keep the report under the scratchpad as `census-before-15778`.
- [ ] **Step 8: Write the benchmark,** 20,000 `T`, medians of 15 runs, in the style of `CypherMatchFromBoundNodeBenchmark`. Each shape with 1 input row (run 20,000 times through the plan cache) and with 10,000 input rows: inline map; WHERE equality; composite key; IN list of 10; range; no index (`U`); no key (`WITH x MATCH (n:U)`); `LOAD CSV` of 10,000 lines; a record id; a label disjunction; a free hop (`(a:A {id: k})-[:R]->(b)`); then `LIMIT 10` after the inline map, after no index and after no key. Control: the same lookup by parameter in a single `MATCH`.
- [ ] **Step 9: Commit** (`test(#15778): pin the rows of a MATCH that looks up nodes by a value of the input row`). This commit is the "before" of Task 4.

### Task 1: Route and plan the free parts, both paths alive

**Files:**
- Modify: `planner/CypherExecutionPlanner.java` (`segmentRoute`), `optimizer/CypherOptimizer.java` (`planFromInputRows`, `buildExpansionChain`), `optimizer/DisconnectedPatternJoinPlanner.java`, `executor/operators/InputRows.java`, `executor/operators/CartesianProduct.java`, `executor/operators/ValueHashJoin.java`
- Test: `CypherMatchLookupByRowValueTest`, `planner/MatchSegmentTest.java`, `executor/operators/CartesianProductTest.java`, `executor/operators/ValueHashJoinTest.java` (create the two if missing)

**Interfaces:**
- Produces:
  - `DisconnectedPatternJoinPlanner.EntryJoin joinEntry(Unit left, List<Unit> candidates, List<BooleanExpression> conjuncts)`, with `record EntryJoin(Unit joined, String entryNode, Set<BooleanExpression> decided)`. `candidates` are the lone-node units of one free part; `decided` are the conjuncts the join decides exactly (the entry node's own, pushed into its seek or scan). Never `HASH_JOIN_BUILD_LEFT`. An index seek keyed from the left row is taken whenever one qualifies, whatever its cost: it is what the steps do per row.
  - `InputRows.ROWS_WITHOUT_ESTIMATE = 100`, the estimate of a segment with no bound node.
  - `buildExpansionChain(..., List<String> boundAtStart, Map<Integer, Set<String>> relationshipsBoundBefore)`: `inputNodes` renamed, and the relationship variables per clause an earlier chain of the segment bound.
  - `CartesianProduct.setReexecuteRightPastBudget(boolean)` and `ValueHashJoin.setReexecuteRightPastBudget(boolean)`: past the buffer budget, the operator drops its buffer and executes its right input again for each later left row (the hash join keeps the rows of the probe row's key), instead of failing.

- [ ] **Step 1: Write the planning pins** in `CypherMatchLookupByRowValueTest`: `aKeyWithAnIndexIsSoughtPerRow` (EXPLAIN shows `InputRows` and `IndexNestedLoopJoin`, no scan of `T`), `aKeyWithoutIndexProbesOneScan` (`ValueHashJoin`), `noKeyIsAProduct` (`CartesianProduct`), `aFreePartIsSoughtFromAnotherOne` (two `IndexNestedLoopJoin`), `relationshipsOfOneMatchStayDistinctAcrossTheJoin`, `aLargeTypeJoinedOntoFewRowsStillAnswers` (`QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP` set to 1,000 on the database, 5,000 `U`, 1 and 3 input rows, keyed and not keyed: rows equal to the steps', no exception).
- [ ] **Step 2: Write the operator tests:** `pastTheBudgetTheRightSideIsExecutedAgain` for both operators: rows equal to the buffered run, the right side opened once per left row after the overflow, the left side never read ahead.
- [ ] **Step 3: Run them.** Expected: FAIL (the segment is on the steps; the setters do not exist).
- [ ] **Step 4: Implement the overflow mode** of `CartesianProduct` and `ValueHashJoin`. Off by default: nothing else changes.
- [ ] **Step 5: Implement `joinEntry`,** reusing `choose`, `indexNestedLoop`, `multiTypeIndexNestedLoop` and `join`. The left unit's variables are the segment's `boundNames` plus what the joins and chains before bound.
- [ ] **Step 6: Plan the free parts in `planFromInputRows`:** start from `InputRows` (no node when nothing is bound, then the anchor is the first entry node), the input-only filter, the chain of the bound parts; then, per free part in pattern order, `joinEntry` with the overflow mode on, and the chain of the free parts with `boundAtStart` = input nodes plus entry nodes and `relationshipsBoundBefore` from the first chain. `applyFilterPushdown` skips `decidedOnInput` and every `EntryJoin.decided`. The entry node's scan gets the pattern's properties, so a constant partition key prunes. Every no-plan exit names an `OptimizerDecline` (`OptimizerDeclineCensusTest`).
- [ ] **Step 7: Stop routing the shape away:** `segmentRoute` no longer returns `MATCH_WITHOUT_BOUND_NODE` (the constant stays until Task 3). An optimizer decline still keeps the steps here. Update the expected route of the `MatchSegmentTest` rows that named it.
- [ ] **Step 8: Run** the pins on both paths, `MatchSegmentTest`, `CypherMatchFromBoundNodeTest`, `OptimizerDeclineTest`, `CypherPlanningObserverTest`, `CypherMatchPlanningRegressionTest`, `InputRowsTest`. Expected: PASS. A route assertion that changes is listed for the PR.
- [ ] **Step 9: Run the shadow suite** and compare with `census-before-15778`. Expected: no mismatch on a moved segment. A mismatch that comes from the steps is a bug with its own issue.
- [ ] **Step 10: Commit** (`feat(#15778): a MATCH that looks up nodes by a value of the input row runs on the optimizer`).

### Task 2: The fast paths of the steps, each matched or kept on a named route

**Files:**
- Modify: `executor/operators/MultiTypeIndexNestedLoopJoin.java`, `optimizer/DisconnectedPatternJoinPlanner.java`, `executor/steps/MatchNodeStep.java` (extract only), `planner/CypherExecutionPlanner.java`, `planner/LegacyRoute.java`
- Create: `executor/operators/IdNestedLoopJoin.java`, `executor/RowIdLookup.java`
- Test: `CypherMatchLookupByRowValueTest`, `executor/operators/IdNestedLoopJoinTest.java`

**Interfaces:**
- Consumes: `joinEntry`, `EntryJoin` from Task 1.
- Produces:
  - `MultiTypeIndexNestedLoopJoin(PhysicalOperator left, String variable, List<String> labels, boolean labelDisjunction, Map<String, EquiJoinKey> keys, InListJoinKey inList, BooleanExpression rightFilter, double estimatedCost, long estimatedCardinality)`, `record InListJoinKey(String property, Expression list)` (null when none). It reads through `MultiTypeNodeIndexPlan.of`/`ofInList` and `MultiTypeNodeLookup.open`/`openInList`, as the steps do.
  - `RowIdLookup.vertexOf(Object id, List<String> labels, boolean labelDisjunction, Database database)`: the vertex a value read from the row names, or null; the steps' `dynamicIdExpression` branch calls it too.
  - `IdNestedLoopJoin(PhysicalOperator left, String variable, List<String> labels, boolean labelDisjunction, Expression id, BooleanExpression rightFilter, double estimatedCost, long estimatedCardinality)`.
  - `LegacyRoute.RANGE_FROM_THE_INPUT_ROW`.

Each item: a pin (EXPLAIN names the operator, rows on both paths), its benchmark line from Task 0, and one line in the PR.

- [ ] **Step 1: Per-row index seek.** Inline map, WHERE equality, composite whole key and LSM prefix, key plus constant: `IndexNestedLoopJoin` already. Pin `everyKeyShapeIsSought`.
- [ ] **Step 2: IN list from the row, several types, a label disjunction.** Write `anInListFromTheRowIsSought`, `aLabelDisjunctionIsSought`, `aNodeWithoutLabelIsSought`; run (FAIL); generalize `MultiTypeIndexNestedLoopJoin` and teach `joinEntry` the `n.p IN <row expression>` conjunct and the disjunction; run (PASS).
- [ ] **Step 3: A record id from the row.** Write `IdNestedLoopJoinTest` (a RID, an `elementId` text, an `id()` number, null, a value of another kind, a vertex of another label: the rows of the steps) and `aRecordIdFromTheRowIsLookedUp`; run (FAIL); extract `RowIdLookup` from `MatchNodeStep`, implement `IdNestedLoopJoin`, plan it for `id(n) = expr` and `elementId(n) = expr` with `expr` of the left row; run (PASS).
- [ ] **Step 4: Range and `STARTS WITH` from the row.** `segmentRoute` returns `RANGE_FROM_THE_INPUT_ROW` when the free part has such a bound on a property an ordered index covers. Pin `aRangeFromTheRowKeepsItsRoute`. Without such an index the bound is a filter over the product.
- [ ] **Step 5: Partition pruning, the cached walk, the scan hash, the count shortcuts.** Pin `aConstantPartitionKeyPrunes` (EXPLAIN shows `[partition:`). The cached walk and the scan hash are the product buffer and the hash join. A count shortcut of `AggregationShortcutPlanner` that takes the clause before the segment keeps it: pin `WITH x MATCH (n:T) RETURN count(n)`.
- [ ] **Step 6: Write `oneCachedPlanServesOneRowAndManyRows`** (Review Focus 5).
- [ ] **Step 7: Run the benchmark** on this commit and on Task 0's, two runs each. A shape slower beyond the spread is fixed here. If `LIMIT 10 after no index` is the slower one, `ValueHashJoin` fills its table while it answers the first probe row, so a `LIMIT` met on that row stops the build. If a slowdown cannot be fixed, **stop and ask the user**, with the numbers.
- [ ] **Step 8: Run** Task 1's selection plus `IdNestedLoopJoinTest` and `CypherUnlabelledAnchorTest` (the other user of `MultiTypeIndexNestedLoopJoin`). Expected: PASS.
- [ ] **Step 9: Commit** (`feat(#15778): the per-row lookups of the steps run on the optimizer`).

### Task 3: Strict failure, census per segment, the old route

**Files:**
- Modify: `planner/CypherExecutionPlanner.java`, `planner/LegacyRoute.java`, `planner/CypherPlanningObserver.java`, `engine/src/test/java/com/arcadedb/query/opencypher/paths/ShadowObserver.java`
- Test: `planner/OptimizerFailureTest.java`, `planner/CypherPlanningObserverTest.java`, `paths/ShadowObserverTest.java`, `planner/MatchSegmentTest.java`

- [ ] **Step 1: Write `aFailureOnASegmentWithAFreePartReachesTheUser`** in `OptimizerFailureTest`, as #15777 did for a bound node. Run: FAIL (the steps answer).
- [ ] **Step 2: Make the moved shape strict.** Run: PASS.
- [ ] **Step 3: Delete `MATCH_WITHOUT_BOUND_NODE`** and `everyPartHoldsABoundNode`, and update the Javadoc of `segmentRoute` and `LegacyRoute`. Update the route assertions in `MatchSegmentTest`, `CypherPlanningObserverTest` and `ShadowObserverTest` (listed for the PR).
- [ ] **Step 4: Run the shadow suite.** Expected: no `SEGMENT_ROUTE:MATCH_WITHOUT_BOUND_NODE`, `SEGMENT_ROUTE:RANGE_FROM_THE_INPUT_ROW` counted, no mismatch on a moved segment. Keep the report as `census-after-15778`.
- [ ] **Step 5: Commit** (`refactor(#15778): the step-based route of a MATCH without a bound node is gone`).

### Task 4: Proof

- [ ] **Step 1: openCypher and `graph.olap`.** `mvn -o -pl engine -am test -Pfork-isolation -Dsurefire.forkCount=3 -Dtest='com.arcadedb.query.opencypher.**,com.arcadedb.graph.olap.**' -Dsurefire.failIfNoSpecifiedTests=false`. Expected: about 26,476 tests in Maven's `Results:`, 0 failures. A much smaller count means the selection was narrowed: rerun it as written.
- [ ] **Step 2: Every census test.** `mvn -o -pl census -am test -Dtest='com.arcadedb.census.**' -Dsurefire.failIfNoSpecifiedTests=false`. Expected: 0 failures.
- [ ] **Step 3: Server, GraphQL, Bolt, ITs included.** `mvn -o -pl server,graphql -am verify -DskipITs=false -Dtest='*Cypher*' -Dit.test='*Cypher*' -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false`, then `mvn -o -pl bolt -am verify -DskipITs=false -Dtest='com.arcadedb.bolt.**' -Dsurefire.failIfNoSpecifiedTests=false`. Check `lsof -nP -iTCP:2480-2489 -sTCP:LISTEN` first. Expected: 0 failures.
- [ ] **Step 4: Benchmark,** Task 0's commit (in a second worktree under the scratchpad) against the branch, four runs each, alternating, `uptime` recorded per run. Expected: no shape slower beyond the spread of the before runs. A slower one is profiled and fixed here, or **stop and ask the user**, with the numbers.
- [ ] **Step 5: Break it on purpose,** one at a time, and see a pin fail for each: allow `HASH_JOIN_BUILD_LEFT` over the input (`inputOrderIsKept`, the LIMIT pin); drop `relationshipsBoundBefore` (`relationshipsOfOneMatchStayDistinctAcrossTheJoin`); turn the overflow mode off (`aLargeTypeJoinedOntoFewRowsStillAnswers`); cost the index seek instead of preferring it (`oneCachedPlanServesOneRowAndManyRows`); map a null key to a hashable value (the null-key pin).
- [ ] **Step 6: Mark the shape in the design document** ("Done in #15778 (step 3b)" under Tier 1 item 2, naming what stays: writes, subquery bodies, `RANGE_FROM_THE_INPUT_ROW`), commit, and ask the user before the push.

## Risks

- **The input estimate.** With no bound node the input has no estimate (`ROWS_WITHOUT_ESTIMATE`). It only weighs a hash join against a product and orders free parts: an index seek is preferred whatever it costs.
- **The overflow mode trades memory for time.** Past the budget, a product over 10,000 input rows walks its right side 10,000 times, as the steps do without their RID cache. Only a right side past the budget pays it.
- **A free part's expansions run after its join.** With a product they run once per product row; the steps walk the pattern per input row the same way.
