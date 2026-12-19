# Converge the openCypher paths, Step 1: unlabelled anchors on the optimizer - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A `MATCH` with unlabelled or unnamed nodes (`MATCH (n)`, `MATCH ()-[r]->()`, `MATCH (a:A)-[:R*1..3]->(b)`) runs on the optimizer path, returns the same rows, and is no slower.

**Architecture:**
- A new operator, `AllNodesScan`, anchors a pattern on every vertex type. The cross-type index seek of the legacy path moves to a shared class, and a second operator, `MultiTypeNodeSeek`, anchors on it.
- The optimizer stops declining unlabelled components and patterns that name no node. The gate's `UNLABELLED_ANCHOR` branch goes last, once every fast path of the shape has its equivalent.
- `MatchNodeStep` stays: `OPTIONAL MATCH`, a `MATCH` after `WITH` and subquery bodies still use it. It calls the shared seek class.

**Tech Stack:** Java 21, JUnit 5, AssertJ, the both-paths harness of #15724.

**Spec:** `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`, Tier 1 item 1.

**Issue:** #15730, sub-issue of #15593, milestone 27.1.1. One PR.

## What a throwaway spike showed

A naive all-vertex scan behind an open gate, over the openCypher suite in shadow mode (17,331 tests, 59 failing, of which about 17 are the known counter tests):
- **Rows:** no new mismatch between the paths in the read-only statements compared. What is left is #13559 (RID text), #15725 (ghost entries) and noise.
- **Lost index seeks:** 22 failures in `CypherUnlabelledNodeIndexSeekTest`. `MATCH (n {uuid: $u})` scanned every vertex (Task 2).
- **Permissions:** planning counted types the user may not read and refused the statement (`CypherEdgeTypeScanTest`, `CypherUnlabelledNodePlanningTest`, `OneHopPatternFastPathTest.Security`) (Task 1).
- **Plan choice:** the edge-type scan was taken for a source the `WHERE` narrows (Task 3).
- **The gate alone moves little:** 23,770 statements went from `UNLABELLED_ANCHOR` to the decline `UNLABELLED_NODE_FROM_LABEL_SCAN`, so that decline is part of this step (Task 5).

## Prerequisite: #15725

On a ghost entry (an adjacency entry whose edge record is gone), the legacy variable-length walk drops the row and the optimizer keeps it, which is the decided behaviour (#10809). The spec says such a mismatch blocks the move of its shape. #15725 is fixed first, in its own PR, and this branch is rebased on it before Task 4. Otherwise moving variable-length paths would change rows in this PR.

## Scope

| Constant | Statements in the #15728 census | In this PR |
|---|---|---|
| `LegacyRoute.UNLABELLED_ANCHOR` | 27,173 | removed |
| `OptimizerDecline.NO_NAMED_NODE`, `NO_ROWS_WITHOUT_NAMED_NODE` | 511 | removed |
| `OptimizerDecline.UNLABELLED_NODE_FROM_LABEL_SCAN` | 409 | removed |
| `OptimizerDecline.NO_COMPONENT_ANCHOR`, `NO_ANCHOR` | 311 | removed |
| `OptimizerDecline.LABEL_DISJUNCTION_OFF_ANCHOR` | 2,515 | **no**, its own sub-issue: the node has labels, the expansion cannot check an OR of them |
| `OptimizerDecline.UNREPRESENTABLE_LABEL_SET` | 12 | **no**, belongs to label conjunctions (Tier 2) |

A statement that leaves `UNLABELLED_ANCHOR` may still meet another gate branch and stay legacy for that reason.

## Global Constraints

- No change in the rows a query returns. Row order without `ORDER BY`, and `EXPLAIN`/`PROFILE` text, may change.
- A moved shape has no fallback: an optimizer failure on it is an error for the user.
- No operator wraps a legacy step. Code both sides need moves to a shared class.
- No new allocation per row for labelled shapes. `NodeByLabelScan` is not touched.
- Existing tests that assert rows, permissions or records read pass **unmodified**. Only an assertion on plan text, or on which path ran, may be rewritten, and it must still assert the same access (index, id seek, start node). Each one changed is listed in the PR.
- One issue, one PR. A bug found on the way gets its own issue.
- CLAUDE.md style: `final` on parameters and locals, no braces on single statements, imports, AssertJ, never raw wall-clock assertions.

## Review Focus

1. **A user who may not read some vertex type.** Planning must not refuse a statement because it counted that type, and the result must equal today's legacy result, refusal included. Pinned in Task 1 (`planningDoesNotCountADeniedType`) and by the existing `Security` and `RestrictedUser` tests.
2. **A cached plan and a vertex type created later.** The legacy path re-plans every execution, an optimizer plan is cached. The scan and the seek must resolve types and indexes when they run. Pinned in Tasks 1 and 2 (`aTypeCreatedAfterPlanningIsScanned`, `anIndexDroppedAfterPlanningIsNotSought`).
3. **A statement that writes what it scans:** `MATCH (n) CREATE (:X)`, `MATCH (n) DETACH DELETE n`, `MATCH (a), (b) CREATE (a)-[:R]->(b)`. Shadow mode skips writes, so the spike says nothing here. It must end, with the same counters and graph as on the legacy path. Pinned in Task 4 (`writesOverAnAllNodesScanMatchTheLegacyPath`).
4. **A join that seeks an unlabelled node per row:** `MATCH (a:A), (b) WHERE b.uuid = a.ref`. The legacy path can seek an index for each `a`; a hash join would read every vertex. Pinned in Task 3 (`anUnlabelledJoinSideIsSoughtPerRow`).
5. **Edges without a record of their own (light edges), and unidirectional edges.** `MATCH ()-[r]->()` must return them, so an edge-type scan is taken only under the conditions it has today, and a unidirectional hop starts from its source. Pinned in Task 3 (`lightEdgesAreFoundFromAnAllNodesAnchor`, `aUnidirectionalHopStartsFromItsSource`).

---

### Task 0: Pin tests and the performance baseline, before any production change

**Files:**
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/CypherUnlabelledAnchorTest.java`
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/CypherUnlabelledAnchorBenchmark.java` (`@Tag("benchmark")`)

- [ ] **Step 1: Write the row pins.** `CypherUnlabelledAnchorTest` builds types `A`, `B extends A`, `C`, edge types `R` and `U` (unidirectional), a light edge, a self loop, an isolated vertex, and an index on `A.uuid` and `C.uuid`. One parameterized test asserts literal expected rows for:
  - `MATCH (n) RETURN n.id`, also with a `WHERE` range, `n:A`, and an inline map;
  - `MATCH ()-[r]->() RETURN id(r)`, `MATCH (a)-[r]-(b) RETURN a.id, b.id`, `MATCH (a)-[:R]->(b)-[:R]->(c) RETURN a.id, b.id, c.id`;
  - `MATCH (:A)-[:R]->(:C) RETURN 1 AS x`, `MATCH (), () RETURN 1 AS x`;
  - `MATCH (a:A)-[:R*1..3]->(b) RETURN b.id`, `MATCH (a)-[:R*1..2]->(b) RETURN DISTINCT b.id`, `MATCH (a)-[:R*0..1]->(b) RETURN a.id, b.id`;
  - `MATCH (a), (b) WHERE a.uuid = b.uuid RETURN a.id, b.id`, `MATCH (a:A) MATCH (b) RETURN a.id, b.id`;
  - `MATCH (n) WHERE false RETURN n`, `MATCH ()-[:R]->() WHERE false RETURN 1 AS x`;
  - the same `MATCH (n)` on an empty database and on one with no vertex type.
- [ ] **Step 2: Write the write pins**, `writesOverAnAllNodesScanMatchTheLegacyPath`: for each statement of Review Focus 3, plus `MATCH (n) SET n.seen = true` and `MATCH (n) WHERE n.uuid = $u SET n.uuid = $v`, assert the write counters and the resulting counts per type.
- [ ] **Step 3: Run.** `mvn -o test -pl engine -am -Dtest=CypherUnlabelledAnchorTest -Dsurefire.failIfNoSpecifiedTests=false`. Expected: PASS on today's code (the legacy path). A failure here is a wrong expectation, or an existing bug to file.
- [ ] **Step 4: Write the benchmark.** 60,000 labelled vertices over 3 types with 5 edges each, prints the median of 15 runs after warm-up, asserts nothing about time. Shapes: `MATCH (n) RETURN count(n.id)`; `MATCH (n) WHERE n.uuid = $u`; `MATCH (n) RETURN n.id LIMIT 10`; `MATCH ()-[r]->() RETURN count(r.w)`; `MATCH (a:A)-[:R]->(b) RETURN b.id`; `MATCH (a:A)-[:R]->(b)-[:R]->(c) RETURN c.id`; `MATCH (a:A {uuid: $u})-[:R*1..3]->(b) RETURN b.id`; `MATCH (a:A)-[:R*1..3]->(b) RETURN count(DISTINCT b)`; `MATCH (a:A), (b) WHERE b.uuid = a.ref RETURN b.id`.
- [ ] **Step 5: Record the baseline twice**, with nothing else running on the machine. Keep both outputs in the plan workspace.
- [ ] **Step 6: Commit.** `test(#15730): pin the rows of patterns with unlabelled anchors`

### Task 1: `AllNodesScan`, and counts that respect permissions

**Files:**
- Create: `.../executor/operators/AllNodesScan.java`
- Modify: `.../optimizer/statistics/StatisticsProvider.java`, `.../optimizer/AnchorSelector.java`, `.../optimizer/rules/IndexSelectionRule.java`
- Test: `engine/src/test/java/com/arcadedb/query/opencypher/executor/operators/AllNodesScanTest.java`

**Interfaces:**
- Produces:
  - `AllNodesScan(String variable, double estimatedCost, long estimatedCardinality)`, with `pushDownFilter(BooleanExpression)` and `getVariable()`. Types are resolved at execution through `Labels.iterateMatchingVertices(database, List.of(), false)`. It honours the command deadline (`WorkGuard`) and releases scan read-ahead on `close()`, as `NodeByLabelScan` does. Rows go through `NodeByLabelScan.VertexRowFilter`. Plan text: `AllNodesScan(n)`.
  - `long StatisticsProvider.getReadableVertexCardinality()`: the sum over every vertex type the user may read. An unreadable type, or one whose count is refused, is left out (the rule of `MatchStepBuilder.isTypeScanCheaperThanWalk`).
  - `AnchorSelector.evaluateNodeDirect` answers a scan anchor for a node with no label. `selectAnchor` still skips unlabelled nodes until Task 3.

- [ ] **Step 1: Write the failing tests:** `scansEveryVertexTypeOnce` (subtypes not served twice), `appliesThePushedFilter`, `stopsAtTheDeadline`, `aTypeCreatedAfterPlanningIsScanned`, `planningDoesNotCountADeniedType`.
- [ ] **Step 2: Run to see them fail.** `mvn -o test -pl engine -am -Dtest=AllNodesScanTest -Dsurefire.failIfNoSpecifiedTests=false`. Expected: compilation failure.
- [ ] **Step 3: Implement.** `IndexSelectionRule.createAnchorOperator` returns `AllNodesScan` for an anchor with no label that is not an id seek.
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Commit.** `feat(#15730): an optimizer operator that scans every vertex type`

### Task 2: The cross-type index seek, shared by both paths

**Files:**
- Create: `.../executor/MultiTypeNodeLookup.java`, `.../executor/operators/MultiTypeNodeSeek.java`
- Modify: `.../executor/steps/MatchNodeStep.java`, `.../optimizer/AnchorSelector.java`, `.../optimizer/plan/AnchorSelection.java`, `.../optimizer/rules/IndexSelectionRule.java`
- Test: `engine/src/test/java/com/arcadedb/query/opencypher/executor/operators/MultiTypeNodeSeekTest.java`

**Interfaces:**
- Produces:
  - `MultiTypeNodeLookup`: the code of `MatchNodeStep.PlannedCandidates` and what it calls (`lookupByKey`, `rangeSeek` for lossy decimals, `seekKeys`, `walk`), moved and not copied. `open(CommandContext, List<String> labels, boolean disjunction, Map<String, Object> pinned)` and `openInList(..., String property, List<Object[]> keys)` return an iterator, or null when no index answers. It reports the indexes used and is closeable. The index choice stays in `MultiTypeNodeIndexPlan`.
  - `MultiTypeNodeSeek(String variable, Map<String, Object> pinned, InListValues inList, String inListProperty, double cost, long cardinality)`: resolves values and indexes at execution, falls back to the all-vertex walk when no index answers or a value cannot be keyed, and applies its pushed filter in every case. Plan text names the indexes used.
  - `AnchorSelection.isMultiTypeSeek()`. The selector picks it for an unlabelled node pinned by literal or parameter equalities, or an `IN` list, when at least one vertex type has an index that covers it. Cost: the seeks, plus a scan of the readable types no index covers.

- [ ] **Step 1: Move the lookup code; `MatchNodeStep` calls it.** Run `-Dtest=CypherUnlabelledNodeIndexSeekTest,MultiTypeNodeIndexPlanTest,CypherIndexSeekAclTest,CypherIndexReadDuringIndexDdlTest`. Expected: PASS with no test changed.
- [ ] **Step 2: Commit.** `refactor(#15730): the index lookup across vertex types is its own class`
- [ ] **Step 3: Write the failing operator tests:** `seeksTheIndexOfEveryTypeAndWalksTheRest`, `aNullValueMatchesNothing`, `anUnkeyableValueFallsBackToTheWalk`, `anIndexDroppedAfterPlanningIsNotSought`, `aDeniedTypeRefusesTheSeekAsTheWalkDoes`, `aLimitStopsBeforeTheLaterIndexes`, `aWriteOfTheSoughtKeyServesEachVertexOnce`.
- [ ] **Step 4: Run to see them fail**, then implement the operator and the anchor choice. `CypherOptimizer.readRangesFirstWhereWritten` covers the new operator.
- [ ] **Step 5: Run.** Expected: PASS.
- [ ] **Step 6: Commit.** `feat(#15730): the optimizer seeks an unlabelled node in the indexes of every type`

### Task 3: The optimizer plans unlabelled and unnamed components

**Files:**
- Modify: `.../optimizer/CypherOptimizer.java`, `AnchorSelector.java`, `DisconnectedPatternJoinPlanner.java`, `OptimizerDecline.java`, `.../optimizer/plan/LogicalPlan.java`, `.../executor/operators/IndexNestedLoopJoin.java`
- Test: `OptimizerDeclineTest`, `CypherUnlabelledAnchorTest`

- [ ] **Step 1: Write the failing tests.**
  - `OptimizerDeclineTest`: `MATCH (a)<-[:R]-(b)<-[:R]-(c)` and `MATCH (:A)-[:R]->(:B)` now expect a plan.
  - `CypherUnlabelledAnchorTest`, on the plan `CypherOptimizer` builds: `aLabelledNodeIsPreferredToAnAllNodesScan`, `aNarrowedSourceKeepsTheWalk` (no edge-type scan when the `WHERE` narrows the unlabelled source), `lightEdgesAreFoundFromAnAllNodesAnchor`, `aUnidirectionalHopStartsFromItsSource`, `anUnlabelledJoinSideIsSoughtPerRow`.
- [ ] **Step 2: Run to see them fail.**
- [ ] **Step 3: Implement.**
  - `selectAnchor` and `validateAnchorForUnidirectionalEdges` accept unlabelled nodes. `selectAnchor` guards on `getPatternNodes()`, so a pattern with no named node is planned.
  - `LogicalPlan.hasRepresentableLabelSets` accepts an isolated unlabelled node.
  - `edgeTypeScanSeedFor` refuses an unlabelled source that an inline map or a `WHERE` conjunct of its own narrows, the rule of `MatchStepBuilder.isTypeScannableEndpoint`.
  - `IndexNestedLoopJoin` gets a form that seeks through `MultiTypeNodeLookup`, and the join planner chooses it for an unlabelled side whose join property an index of some type covers. As in the legacy path, it is not chosen when a type no index covers holds records.
  - Delete `NO_NAMED_NODE`, `NO_ROWS_WITHOUT_NAMED_NODE`, `NO_ANCHOR` and `NO_COMPONENT_ANCHOR`. An exit that can no longer happen becomes an `IllegalStateException` naming the pattern.
- [ ] **Step 4: Run** the two classes, `OptimizerDeclineCensusTest` (`-pl census -am`), and `com.arcadedb.query.opencypher.optimizer.**`. Expected: PASS.
- [ ] **Step 5: Commit.** `feat(#15730): the optimizer plans patterns whose nodes have no label or no name`

### Task 4: Open the gate for single nodes and variable-length paths

**Files:**
- Modify: `.../planner/CypherExecutionPlanner.java`, `LegacyRoute.java`, `.../executor/AggregationShortcutPlanner.java`
- Test: `LegacyRouteTest`, `CypherPlanningObserverTest`, `BothPathsTest`, `ShadowObserverTest`, `CypherUnlabelledAnchorTest`, `CypherVariableLengthTraversalTest`

- [ ] **Step 1: Write the failing tests.** `LegacyRouteTest`: `MATCH (n) RETURN n` and `MATCH (a:A)-[:R*1..2]->(b) RETURN b` expect `null`. `CypherUnlabelledAnchorTest`: every read-only pin also runs through `BothPaths.assertBothPathsAgree`. `CypherVariableLengthTraversalTest`: `aDistinctCountOverAnUnlabelledEndBuildsNoRowPerEnd`, on the optimizer plan with no graph view.
- [ ] **Step 2: Run to see them fail.**
- [ ] **Step 3: Implement.**
  - `tryCountDistinctEndpoints` accepts a plain `VarLengthExpand` in distinct-endpoint mode, not only a `GAVVarLengthExpand`: `countDistinct` exists on both. `VarLengthExpand` gets an `isDistinctEndpoints()` getter.
  - Delete the `UNLABELLED_ANCHOR` branch and its constant, and the `labeledVariables` set if nothing else reads it.
  - The tests of the harness and the observer that used `MATCH (n)` as "a legacy statement" switch to an `OPTIONAL MATCH`.
- [ ] **Step 4: Run** the classes above, write pins included. Expected: PASS.
- [ ] **Step 5: Commit.** `feat(#15730): the gate sends unlabelled anchors to the optimizer`

### Task 5: Remove the label-scan decline, on evidence

**Files:**
- Modify: `.../optimizer/CypherOptimizer.java`, `OptimizerDecline.java`
- Test: `OptimizerDeclineTest`, `CypherUnlabelledNodePlanningTest`, `CypherLabelMatchingRegressionTest`

The decline exists because #11904 measured the legacy chain a little faster on a two-hop walk from a 60,000-vertex label (382 ms against 413 ms).

- [ ] **Step 1: Write the failing test.** `OptimizerDeclineTest`: `MATCH (a:A)-[:R]->(b) RETURN b` expects a plan.
- [ ] **Step 2: Delete the decline** and `hasUnlabelledNode`. Run the test. Expected: PASS.
- [ ] **Step 3: Run the benchmark twice**, alone on the machine, and compare with Task 0.
  - Within the spread of the two baseline runs: keep.
  - Slower: profile and fix the expansion in this PR. If it cannot be fixed here, **stop and ask the user**, with the numbers. Do not restore the decline silently.
- [ ] **Step 4: Rewrite the plan-text tests** that pin the old choice, under the rule in Global Constraints. The differential tests of #11904 stay.
- [ ] **Step 5: Commit.** `feat(#15730): an unlabelled node no longer sends a label scan to the legacy path`

### Task 6: Prove it, and measure

- [ ] **Step 1: Full openCypher suite.** `mvn -o test -pl engine -am -Dtest='com.arcadedb.query.opencypher.**' -DexcludedGroups=benchmark,slow -Dsurefire.failIfNoSpecifiedTests=false`. Expected: 0 failures.
- [ ] **Step 2: The same in shadow mode**, then the TCK suite in shadow mode. Expected: only the known counter tests fail; no mismatch beyond #13559 and concurrent-writer noise; `ROUTE:UNLABELLED_ANCHOR` and the removed declines are gone from the census. A new counter-test failure is explained by the second run of the statement, or it is a bug.
- [ ] **Step 3: Other users of openCypher.** Run the `bolt`, `graphql` and `server` tests that run Cypher, with `-am`.
- [ ] **Step 4: Final benchmark, twice.** Expected: every shape within the baseline spread, or faster.
- [ ] **Step 5: Dead code.** Search for legacy code only the moved shapes reached (`startsFromUniquelyKeyedTarget`, `tryCountDistinctEndpointsOfSteps`, the edge-type scan seed). Delete what nothing reaches; list in the PR what another shape still uses.
- [ ] **Step 6: Design document.** Correct Tier 1 item 1: the no-plan exits are mostly label disjunctions, not unlabelled patterns, and have their own item.
- [ ] **Step 7: Commit**, then the whole-branch review. Push and PR only after the user's OK. The PR body carries the census before and after, the benchmark table and the plan-text tests that changed.
