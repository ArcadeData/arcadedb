# Converge the openCypher paths, Step 3c: a `MATCH` that receives input rows, in a statement that writes - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `UNWIND $rows AS r MATCH (n:T {id: r.id}) SET n.x = r.x`, and the same with `CREATE`, `MERGE`, `REMOVE` and `DELETE`, runs on the optimizer: same rows, same graph after the statement, and no slower.

**Architecture:** The segments of #15769 and #15778 are planned for a writing statement too. `CypherStepBuilder` already puts an `OptimizedSegmentStep` in the place of the steps of a run of `MATCH` clauses, between the same eager barriers, so routing is a small change. The work is in the joins: what they buffer, seek and execute again has to stay correct while a later clause writes.

**Tech Stack:** Java 21, JUnit 5, AssertJ, the both-paths harness of #15724.

**Spec:** `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`, Tier 1 item 2 (see "Done in #15778 (step 3b)").

**Issue:** #15799, sub-issue of #15593, milestone 27.1.1. One PR, base `c12d4b133a`.

## Scope

- **In:** a segment whose earlier clauses are only `MATCH`, `WITH`, `UNWIND` or `LOAD CSV`, in a statement where `CREATE`, `MERGE`, `SET`, `REMOVE` or `DELETE` follow. This covers the statements refused with `MATCH_AFTER_NON_MATCH` and with `WRITE_AFTER_ROW_SOURCE` (`MATCH (a:A) WITH a SET a.x = 1`).
- **Stays on the steps under a named route:** a segment after a write (new route `MATCH_AFTER_WRITE`), after `CALL`, a subquery or `FOREACH` (`CALL_OR_FOREACH`), a range or `STARTS WITH` bound from the row (`RANGE_FROM_THE_INPUT_ROW`), a pattern naming a relationship bound before, several `MERGE` or `MERGE` with `DELETE` where the gate refuses them today, `OPTIONAL MATCH`, subquery bodies (PR 4).
- **Allowed:** a join that cannot be made safe for some write keeps that shape on the steps under its own named route, listed in the PR.

## Facts the design rests on

- **Two gates:** `CypherExecutionPlanner.plansBySegments` returns false for a writing statement, and `segmentRoute` answers `STATEMENT_WRITES`. `clauseOrderRoute` answers `WRITE_AFTER_ROW_SOURCE` or `MATCH_AFTER_NON_MATCH`, whichever it meets first.
- **The barriers are decided from the clauses, not from the steps** (`CypherEagernessAnalyzer`, `EagerBarriers` in `CypherStepBuilder`). A segment gets the barriers its steps got. Where no barrier is planted, the analyzer judged streaming safe for the way the steps read; the joins read differently, so each such case has to be checked.
- **The steps hold a snapshot in a writing statement:** `MatchNodeStep` keeps the candidates it cached, and builds no scan hash and seeks no range per row unless the statement only reads (`READ_ONLY_STATEMENT_KEY`).
- **`ValueHashJoin` and `CartesianProduct` read their right side again** past the buffer budget (`setReexecuteRightPastBudget`), and for a second left row the planner did not expect. In a writing statement the second read can see what the first rows wrote.
- **`CypherOptimizer.optimize` already guards** `NodeIndexRangeScan`, `NodeIndexSeek` and `IndexNestedLoopJoin` when the statement writes a key of their index (`readRangesFirstWhereWritten`, #10251). `MultiTypeIndexNestedLoopJoin` is not covered.
- **`IndexNestedLoopJoin` walks the label** when its index goes stale or a key cannot be sought: a live walk under a write.
- **`buffersMayReloadRecords`** decides whether a buffer keeps RIDs or records, from the clauses of the statement.
- **`MatchSegment.readLater` counts every name as read** when a write follows, so no binding is dropped.

## Global Constraints

- No change in the rows a statement returns, nor in the graph it leaves. Row order without `ORDER BY`, and `EXPLAIN`/`PROFILE` text, may change, except that input order is kept wherever the steps keep it.
- A moved shape has no fallback: an optimizer failure on it is an error for the user, and the statement's writes roll back.
- No operator wraps a legacy step. Code the steps need too is shared through a helper, never copied.
- A read-only statement pays nothing new, at planning or per row.
- Existing tests that assert rows, the graph, permissions or records read pass **unmodified**. Only an assertion on plan text, or on which path or route ran, may be rewritten. Each one changed is listed in the PR.
- One issue, one PR. A bug found on the way gets its own issue: report it, do not fix it here.
- CLAUDE.md style: `final` on parameters and locals, no braces on single statements, imports, AssertJ, `@Tag("benchmark")` on the benchmark, never a raw wall-clock assertion.
- Public text (PR, commits, Javadoc, test names) describes behaviour only. A permission test is phrased as "a user without read permission on the type gets the same rows as on the steps".
- Commit locally, no attribution lines, never push. Never `git stash`, `git reset --hard`, `rm -rf` or `mvn install`.

## Review Focus

1. **The key being looked up is written:** `UNWIND [1, 2, 3] AS k MATCH (n:T {id: k}) SET n.id = k + 1` changes each node the steps change, once. Pinned in Task 0 (`aSetOfTheKeyLookedUp`).
2. **The matched label grows while it is read:** `UNWIND [1, 2] AS k MATCH (n:T {id: k}) CREATE (:T {id: k + 1})` ends and creates what the steps create. Pinned in Task 0 (`aCreateOfTheLabelMatched`).
3. **A join past its budget while a later clause writes** does not pair a row with what the statement wrote. Pinned in Task 1 (`aJoinPastItsBudgetDoesNotReadWhatTheStatementWrote`).
4. **A node a later row matches again is deleted:** `UNWIND [1, 1] AS k MATCH (n:T {id: k}) DELETE n` answers as the steps. Pinned in Task 0 (`aDeleteOfANodeALaterRowMatches`).
5. **An error midway leaves the graph as it was.** Pinned in Task 2 (`anErrorAfterSomeRowsLeavesTheGraphAsItWas`).

---

### Task 0: The harness compares writes, the pins and the benchmark, before any production change

**Files:**
- Modify: `engine/src/test/java/com/arcadedb/query/opencypher/paths/BothPaths.java`, `BothPathsTest.java`
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/CypherMatchInputRowsWriteTest.java`
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/CypherMatchInputRowsWriteBenchmark.java` (`@Tag("benchmark")`)

**Interfaces:**
- Produces: `BothPaths.compareWrites(Consumer<Database> fixture, String query, Map<String, Object> parameters)` returning `Outcome`, and `BothPaths.assertBothPathsWriteAlike(...)` with the same parameters. Task 3 reuses its graph comparison.

- [ ] **Step 1: Tests of the harness.** In `BothPathsTest`: two paths that write the same graph agree; a planner fed by the test whose plan writes a different property is a `MISMATCH` although its rows are the same; a statement the optimizer does not plan is `NOT_OPTIMIZED`; one that throws on both paths is `BOTH_FAILED` and leaves both graphs as they were.
- [ ] **Step 2: Implement `compareWrites`.** Each path runs on its own database built by the same fixture, in its own transaction. After it, the rows are compared as `compare` does, and the graphs as multisets: vertices by types and properties, edges by type, properties and the identity of both ends. Compare by content, not by RID.
- [ ] **Step 3: Row and graph pins** in `CypherMatchInputRowsWriteTest`, with literal expected rows and graph, on today's paths. Reads: an indexed key, a key without index, no key, a composite key, an IN list, a label disjunction, a node without label, a record id from the row, a bound node expanded (`MATCH (a) WITH a MATCH (a)-[:R]->(b)`), two free parts (`MATCH (a:T {id: r.a}), (b:T {id: r.b})`), `LOAD CSV`. Writes after them: `SET` of another property, `SET n += r`, `REMOVE`, a label `SET`, `CREATE` of a node and of a relationship, `MERGE` of a relationship with `ON CREATE`/`ON MATCH`, `DELETE`, `DETACH DELETE`. Plus Review Focus 1, 2 and 4; duplicate, null and missing keys; no input rows; `RETURN ... LIMIT` after the write; `MATCH (a:A) WITH a SET a.x = 1`; and a `MATCH` after the write in the same statement.
- [ ] **Step 4: Each pin also calls the harness.** Until Task 2 the verdict is `NOT_OPTIMIZED`: assert it through one helper, `assertPin`, so that Task 2 changes one line.
- [ ] **Step 5: Benchmark**, in the style of `CypherMatchLookupByRowValueBenchmark`: 1 row and 10,000 rows; indexed key with `SET`, `CREATE` of a relationship between two sought nodes, `MERGE` of one, `DELETE`; key without index with `SET`; `MATCH ... WITH ... SET`. Record the "before" numbers, 4 runs, in the report.
- [ ] **Step 6: Run** the two test classes and `com.arcadedb.query.opencypher.paths.**`. Expected: green, with no production file changed. Commit.

### Task 1: The joins are safe while the statement writes

**Files:**
- Modify: `optimizer/CypherOptimizer.java`, `optimizer/DisconnectedPatternJoinPlanner.java`, `executor/operators/ValueHashJoin.java`, `CartesianProduct.java`, `IndexNestedLoopJoin.java`, `MultiTypeIndexNestedLoopJoin.java`, `IdNestedLoopJoin.java` as needed (under `engine/src/main/java/com/arcadedb/query/opencypher/`)
- Test: `CypherMatchInputRowsWriteTest`, and the operator tests of the joins changed

**Interfaces:**
- Consumes: the harness of Task 0.
- Produces: plans that are correct for a writing statement. The route stays closed: tests reach the plans through a planner subclass that opens it (`plansBySegments`/`segmentRoute` made overridable for tests if they are not).

- [ ] **Step 1: Table of hazards, in the report.** For every operator a segment can hold and every kind of write, say whether a barrier separates them, and if not, what the operator reads after the first write and why it equals what the steps read. The rows without a good answer are the work of this task.
- [ ] **Step 2: Failing tests**, one per hazard found, each comparing with the steps. At least: `aJoinPastItsBudgetDoesNotReadWhatTheStatementWrote` for `ValueHashJoin` and for `CartesianProduct` (budget lowered by `QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP`), a second left row where one was expected, a multi-type seek by the prefix of an index the statement writes, a label walk after a stale index, buffered records changed by a `SET`.
- [ ] **Step 3: Fix each one.** In order of preference: keep the plan and make the operator read a snapshot; let the planner choose another join for a statement that writes what the right side reads; a named route. A join must not fail for its budget where the steps answer. Nothing may be paid by a read-only statement.
- [ ] **Step 4: Run** the openCypher selection and commit. Expected: 0 failures, no route changed.

### Task 2: The route opens

**Files:**
- Modify: `planner/CypherExecutionPlanner.java`, `planner/LegacyRoute.java`, `planner/MatchSegment.java` (Javadoc), `executor/CypherStepBuilder.java` and `executor/CypherExecutionPlan.java` if a check on the way refuses the plan
- Test: `CypherMatchInputRowsWriteTest`, `MatchSegmentTest`, `CypherPlanningObserverTest`, `OptimizerFailureTest`

- [ ] **Step 1: Failing tests.** `assertPin` now expects `AGREE` for every shape in scope and names the route of the others. `MatchSegmentTest`: a segment after `CREATE`, `MERGE`, `SET`, `REMOVE` or `DELETE` is `MATCH_AFTER_WRITE`. `OptimizerFailureTest`: what the optimizer throws on such a segment reaches the user, while planning and while running. `anErrorAfterSomeRowsLeavesTheGraphAsItWas`.
- [ ] **Step 2: Open it.** `plansBySegments` accepts a writing statement, for `WRITE_AFTER_ROW_SOURCE` as well. `segmentRoute` loses `STATEMENT_WRITES` and gains `MATCH_AFTER_WRITE`. Delete the constant `STATEMENT_WRITES`; a segment the optimizer declines keeps its steps, as today.
- [ ] **Step 3: A user without read permission on the type** gets the same answer as on the steps, for each join.
- [ ] **Step 4: Tests that pin step plans** for a moved shape: rewrite the plan text to the optimizer's operator, or keep the steps with `CALL { RETURN 1 AS x }` when the step itself is what is tested. Search every module, not only the openCypher package: `CypherExecutionPlan` text is asserted in `query.sql`, `engine` and server tests too. List each one in the report.
- [ ] **Step 5: Run** the full checks below. Commit.

### Task 3: The shadow census compares writes

**Files:**
- Modify: `engine/src/test/java/com/arcadedb/query/opencypher/paths/ShadowObserver.java`, `ShadowObserverTest.java`, `Verdict.java` if needed

- [ ] **Step 1: Tests**, then compare a writing statement in shadow mode. Run each path in a transaction of its own that is rolled back, and compare rows and graph with the comparison of Task 0. Compare only when no transaction with changes is open, the graph is small enough to read (state the cap), and the statement creates no type; count everything else as `WRITE_SKIPPED`, one counter per reason. The comparison must not leave anything behind for the test that runs the statement.
- [ ] **Step 2: Run the shadow census** (command in the ledger) and compare with `/Users/frank/projects/arcade/arcadedb/.superpowers/sdd/census-after-15778/report-66945.tsv`. Save the new report under `/Users/frank/projects/arcade/arcadedb/.superpowers/sdd/census-after-15799/`.
- [ ] **Step 3: Explain every new mismatch** on a moved shape. A real difference is a defect of this PR and is reported as such. Commit.

### Task 4: Full checks, benchmark, mutations, design doc

- [ ] **Step 1: Merge `origin/main`** and run the full checks below.
- [ ] **Step 2: Benchmark "after"** against "before", alternating, 4 runs each. Any shape slower by more than 5% is reported, not hidden.
- [ ] **Step 3: Mutations:** undo each fix of Task 1 and the `MATCH_AFTER_WRITE` check one at a time; each has to turn a test red. Name it.
- [ ] **Step 4: Design doc:** add "Done in #15799 (step 3c)" under Tier 1 item 2, with what stays on the steps, and correct item 7 of Tier 3, whose write after a row source is moved here. Commit.

## Full checks

Read the counts from Maven's `Results:` lines.

1. `mvn -o -pl engine -am test -Pfork-isolation -Dsurefire.forkCount=3 -Dtest='com.arcadedb.query.opencypher.**,com.arcadedb.graph.olap.**' -Dsurefire.failIfNoSpecifiedTests=false` (about 26,577 tests)
2. The same with `-Dtest='com.arcadedb.query.sql.**,com.arcadedb.engine.**' -DexcludedGroups=benchmark,slow,vector` (about 13,143; `InsertFromSelectTest` errors under fork isolation, run it alone)
3. Every other test class, in any module, that runs Cypher: find them by searching `src/test` for `"opencypher"` and `"cypher"`.
4. `mvn -o -pl census -am test -Dtest='com.arcadedb.census.**' -Dsurefire.failIfNoSpecifiedTests=false` (64 tests)

Known flakes, to run alone when red: `CypherMergeSetRegressionTest.mergeThenSetLabelScalesLinearlyWithTheRows`, `CypherTypedConstraintTest.concurrentUnnamedConstraintsAreRecordedOnceEachUnderDistinctNames`.
