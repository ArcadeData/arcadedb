# Converge the openCypher paths, Step 3a: a `MATCH` that starts from a bound node - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** In a statement that only reads, a `MATCH` that starts from a node an earlier clause bound, such as `MATCH (a:A) WITH a MATCH (a)-[:R]->(b)`, runs on the optimizer path, returns the same rows, and is no slower.

**Architecture:** A *segment* is a run of consecutive `MATCH` clauses. The optimizer plans each segment on its own, once per statement. A new leaf operator, `InputRows`, streams the rows of the clause before into that plan. The clause steps between segments stay as they are: `CypherStepBuilder.buildExecutionStepsWithOrder` puts one step in the place of the segment's `MATCH` steps.

**Tech Stack:** Java 21, JUnit 5, AssertJ, the both-paths harness of #15724.

**Spec:** `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`, Tier 1 item 2.

**Issue:** #15769, sub-issue of #15593, milestone 27.1.1. One PR. Starts after #15768 is merged.

## Scope

- **In:** a segment that is not `OPTIONAL`, in a read-only statement, where every connected part of the pattern holds a node the input row binds. Also the first segment of such a statement, which has no input rows.
- **Stays on the steps, for its own issue:**
  - a part of the pattern with no bound node, such as `UNWIND $rows AS r MATCH (n:T {id: r.id})` (PR 2);
  - a statement that writes (PR 3), and subquery bodies (PR 4);
  - a pattern that names a relationship an earlier clause bound;
  - whatever `legacyRoute()` refuses for the shape of the pattern itself: path variables, filters on a fixed-length relationship, label conjunctions and the others.
- The route is decided **per segment**. A segment that moves has no fallback. One that does not move uses its steps, also beside one that does.

## Facts the design rests on

- **A cached plan is shared by every thread.** The operators therefore keep no state of one execution, and `InputRows` cannot hold its input in a field. The step leaves it in the `CommandContext` and the operator takes it at `execute`.
- **`ExpandAll`, `ExpandInto` and `VarLengthExpand` copy the whole input row** (`ResultInternal.copyBindings`), so other variables pass through. `GAVFusedChainOperator` is not checked yet: Task 0 pins it.
- **`ExpandAll` and `ExpandInto` cast the bound value to `Vertex`.** A value that is not a node would throw, where the steps drop the row. `InputRows` drops it first.
- **Four rewrites judge the whole statement:** `DistinctEndsRewrite`, `orderByIndex`, `rowOrderIsInvisible` and the folded count of the fused chain. None may apply to a segment whose rows another clause reads.
- **Reads are checked for the whole statement already** (`ReadPatternTypes`, kept on the cached `PhysicalPlan`). Segment plans hang from that object, so the check still covers them.

## Global Constraints

- No change in the rows a query returns. Row order without `ORDER BY`, and `EXPLAIN`/`PROFILE` text, may change.
- A moved shape has no fallback: an optimizer failure on it is an error for the user.
- No operator wraps a legacy step.
- A segment is planned once per statement, never per input row. Rows stream: a `LIMIT` after the segment stops the reading before it.
- A statement with a single segment pays nothing new, at planning or per row.
- Existing tests that assert rows, permissions or records read pass **unmodified**. Only an assertion on plan text, or on which path ran, may be rewritten. Each one changed is listed in the PR.
- One issue, one PR. A bug found on the way gets its own issue.
- CLAUDE.md style: `final` on parameters and locals, no braces on single statements, imports, AssertJ, never raw wall-clock assertions.

## Review Focus

1. **The bound value is null, is not a node, or lacks the label the `MATCH` asks for.** No row comes of it, and no exception. Pinned in Task 0 (`aBoundValueThatIsNotAMatchingNodeGivesNoRow`).
2. **Duplicate input rows.** `UNWIND [1, 1] AS x MATCH ... WITH x, a MATCH (a)-[:R]->(b)` keeps both. Pinned in Task 0 (`everyInputRowIsMatched`).
3. **Relationships are distinct within one `MATCH` and reusable across two**, also when the first one's relationship variable is carried by the row. Pinned in Task 0 (`aRelationshipOfAnEarlierMatchIsWalkedAgain`).
4. **One cached plan run by several threads at once**, each with its own input rows. Pinned in Task 2 (`aCachedPlanServesTwoExecutionsAtOnce`).
5. **A variable only a later clause reads.** A value carried past the segment, or a relationship bound in it and read two clauses later, is still there. Pinned in Task 0 (`whatLaterClausesReadIsKept`).

---

### Task 0: Row pins and the performance baseline, before any production change

**Files:**
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/CypherMatchFromBoundNodeTest.java`
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/CypherMatchFromBoundNodeBenchmark.java` (`@Tag("benchmark")`)

**Interfaces:**
- Produces: `CypherMatchFromBoundNodeTest.rows(String)`, each row as its values joined by a dash, and the fixture the later tasks extend.

- [ ] **Step 1: Write the row pins** with literal rows, over types `A`, `B`, `C`, `BC extends B, C`, edge types `R`, `S`, with a self loop, parallel edges and a vertex without edges. One test per line of Review Focus 1, 2, 3 and 5, and one for each of:
  - `WITH` with an alias (`WITH a AS x MATCH (x)-->(b)`), with `DISTINCT`, with an aggregate, with `ORDER BY ... SKIP ... LIMIT`, and with a `WHERE`;
  - both ends of a hop bound; a hop that closes a cycle; the hop written from the unbound end (`(b)-[:R]->(a)`);
  - two hops; variable length; an undirected hop; `(a)` alone, with and without a label;
  - a `WHERE` that reads a carried value (`WHERE b.id > x`), and one that reads only input values;
  - two bound nodes that share no relationship: `WITH a, c MATCH (a)-[:R]->(b), (c)-[:S]->(d)`;
  - three segments; no input rows; `UNWIND collect(a) AS a MATCH (a)-->(b)`; a nullable node from `OPTIONAL MATCH`.
- [ ] **Step 2: Run the same pins through a graph analytical view** (`throughAViewTheRowsAreTheSame`), the two-hop one included: it reaches the fused chain.
- [ ] **Step 3: Run them.** `mvn -o -pl engine -am test -Dtest=CypherMatchFromBoundNodeTest -Dsurefire.failIfNoSpecifiedTests=false`. Expected: PASS on the current code.
- [ ] **Step 4: Write the benchmark,** 20,000 `A`, 10 edges each, medians of 15 runs: one hop from all `A`; one hop after `ORDER BY ... LIMIT 10`; two hops; both ends bound; variable length `*1..2`; `LIMIT 10` after the segment; a statement of one input row, run 20,000 times through the plan cache; control: the same one hop in a single `MATCH`.
- [ ] **Step 5: Commit** (`test(#15769): pin the rows of a MATCH that starts from a bound node`). This commit is the "before" of Task 4.

### Task 1: Plan one segment

**Files:**
- Create: `engine/src/main/java/com/arcadedb/query/opencypher/planner/MatchSegment.java`
- Modify: `planner/CypherExecutionPlanner.java`, `optimizer/CypherOptimizer.java`, `optimizer/plan/LogicalPlan.java`, `optimizer/plan/PhysicalPlan.java`
- Test: `engine/src/test/java/com/arcadedb/query/opencypher/planner/MatchSegmentTest.java`

**Interfaces:**
- Produces:
  - `record MatchSegment(int firstClause, int lastClause, List<MatchClause> matches, Set<String> boundNodes, Set<String> boundNames, Set<String> readLater)`, with `static List<MatchSegment> of(CypherStatement)`. `boundNodes` are the pattern nodes the input binds; `boundNames` is everything the input row holds; `readLater` is what any later clause reads.
  - `LegacyRoute CypherExecutionPlanner.segmentRoute(MatchSegment)`, null when the optimizer plans it.
  - `CypherOptimizer.forSegment(DatabaseInternal, CypherStatement, MatchSegment, Map<String, Object>)`.
  - `PhysicalPlan.ofSegments(Map<Integer, PhysicalPlan>)`, keyed by `firstClause`, with a null root, and `PhysicalPlan getSegment(int firstClause)`.

- [ ] **Step 1: Write `MatchSegmentTest`.** For each statement, the expected segments, `boundNodes`, `readLater` and route. Cases: the scope list above, an alias, a `WITH` that drops a name which the next `MATCH` then binds afresh (not bound), `WITH *`, and `RETURN *` (everything is read later).
- [ ] **Step 2: Run it.** Expected: FAIL to compile, `MatchSegment` does not exist.
- [ ] **Step 3: Implement `MatchSegment`,** reusing `CypherReferencedVariables` and `CypherVariableUsage` for `readLater`. Where they answer "unknown", every name counts as read.
- [ ] **Step 4: Split `legacyRoute()`** so that the checks on the shape of the patterns take a `List<MatchClause>`. The gate and `segmentRoute` share them, and the gate's answer for every statement stays the same. Add the route `MATCH_WITHOUT_BOUND_NODE` for PR 2's shape.
- [ ] **Step 5: Make the optimizer read the segment** for its clauses, filters and read variables, and skip the four whole-statement rewrites for a segment that is not the whole statement.
- [ ] **Step 6: Run** `MatchSegmentTest`, `OptimizerDeclineTest`, `CypherPlanningObserverTest`, `CypherMatchPlanningRegressionTest`. Expected: PASS, the existing three unmodified.
- [ ] **Step 7: Commit** (`refactor(#15769): the optimizer can plan one run of MATCH clauses`). Nothing routes to it yet.

### Task 2: `InputRows`, and the step that runs a segment

**Files:**
- Create: `engine/src/main/java/com/arcadedb/query/opencypher/executor/operators/InputRows.java`
- Create: `engine/src/main/java/com/arcadedb/query/opencypher/executor/steps/OptimizedSegmentStep.java`
- Modify: `optimizer/CypherOptimizer.java`, `executor/CypherStepBuilder.java`, `planner/CypherExecutionPlanner.java`
- Test: `CypherMatchFromBoundNodeTest`, `engine/src/test/java/com/arcadedb/query/opencypher/executor/operators/InputRowsTest.java`

**Interfaces:**
- Consumes: `MatchSegment`, `CypherOptimizer.forSegment`, `PhysicalPlan.getSegment` from Task 1.
- Produces: `InputRows(int segment, String[] nodes, TargetLabels[] labels, double estimatedRows)`; `static void InputRows.feed(CommandContext, int segment, ResultSet rows)`.

- [ ] **Step 1: Write `InputRowsTest`:** passes every value of a row; drops a row whose node is null, is a map, a relationship or a vertex without the label; pulls from its source only what it is asked for; closing it closes the source; two executions of one operator in two contexts do not see each other's rows.
- [ ] **Step 2: Run it.** Expected: FAIL to compile.
- [ ] **Step 3: Implement both classes.** `OptimizedSegmentStep` feeds the previous step's rows to the operator tree on the first pull, pulls in batches of the size it is asked for, and closes the tree and the previous step, as `OptimizedMatchStep` does (#7010).
- [ ] **Step 4: Start the plan from `InputRows`** in `CypherOptimizer`: every bound node is bound from the beginning, hops are ordered from there, and two parts of the pattern with bound nodes extend **one** chain. They are not crossed with each other, which would multiply the input rows.
- [ ] **Step 5: Use the segment plan in `buildExecutionStepsWithOrder`,** in place of `buildMatchStep`, for every clause of a planned segment. The eagerness calls and `boundVariables` updates around it stay.
- [ ] **Step 6: Write `aCachedPlanServesTwoExecutionsAtOnce`,** two result sets of one cached query read in turns, and `aLimitAfterTheSegmentStopsTheReading`, on records read.
- [ ] **Step 7: Run** the pins on both paths with `BothPaths.assertBothPathsAgree`. `BothPaths.LegacyPlanner` also has to refuse segment plans: override the hook Task 1 adds beside `optimize()`. Expected: PASS.
- [ ] **Step 8: Commit** (`feat(#15769): a MATCH that starts from a bound node runs on the optimizer`).

### Task 3: Fast paths, census and the old route

**Files:**
- Modify: `executor/CypherStepBuilder.java`, `planner/CypherPlanningObserver.java`, `planner/LegacyRoute.java`, `engine/src/test/java/com/arcadedb/query/opencypher/paths/ShadowObserver.java`

- [ ] **Step 1: List what the steps do faster for this shape** and give the optimizer the same where it is missing: the input-only conjuncts applied once per input row (#15390, #15417), the distinctness proof on inline properties in `HopEdgeTrackingAnalyzer`, a walk from the bound end (#13621), `SemiJoinStep`, and the count shortcuts of `AggregationShortcutPlanner`. A shortcut that takes the clause before the segment does keeps it. Write one line per item in the PR.
- [ ] **Step 2: Count routes per segment** in the observer, so that the census shows what stayed on the steps and why.
- [ ] **Step 3: Run the shadow suite** and compare with `.superpowers/sdd/census-after-15730`. Expected: no mismatch on a moved segment. A mismatch that comes from the steps is a bug with its own issue.
- [ ] **Step 4: Make the moved shape strict:** an optimizer failure on a planned segment reaches the user. Pin it in `OptimizerFailureTest`.
- [ ] **Step 5: Commit** (`refactor(#15769): the step-based route of a MATCH from a bound node is gone`).

### Task 4: Proof

- [ ] **Step 1: Suites.** openCypher with the TCK and `graph.olap` on forks (`-Pfork-isolation -Dsurefire.forkCount=3`), **every** test of the census module, then the Cypher tests of server, GraphQL and Bolt on one fork. Expected: 0 failures.
- [ ] **Step 2: Benchmark,** the commit of Task 0 against the branch, four runs each, alternating, with nothing else running. Expected: no shape slower beyond the spread of the old runs. A slower one is profiled and fixed here. If it cannot be, **stop and ask the user**, with the numbers.
- [ ] **Step 3: Break it on purpose.** Remove in turn the label check of `InputRows`, the null check, and the per-clause scope of uniqueness. Expected: a pin fails for each.
- [ ] **Step 4: Mark the shape in the design document** and commit. Ask the user before the push.

## Risks

- **One input row, many executions.** The per-statement cost matters more than the per-row cost here. The benchmark has a line for it, and PR 4 (subquery bodies) depends on it.
- **The count shortcuts look at clauses on both sides of a segment.** They run before the segment is planned, as today. If one claims a clause that was planned, the plan is unused work at planning time, never a wrong row.
