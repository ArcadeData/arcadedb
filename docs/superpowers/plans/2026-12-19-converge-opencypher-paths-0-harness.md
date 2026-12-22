# Converge the openCypher paths, Step 0: the both-paths harness and the route census - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give every later move of #15593 a way to prove that the optimizer path and the legacy path return the same rows, and a census that says, per query, why a statement still runs on the legacy `MATCH` code.

**Architecture:**
- The gate and the optimizer stop answering a bare `false` or `null`. They name their reason with an enum constant: `LegacyRoute` for each gate branch, `OptimizerDecline` for each "no plan" exit of `CypherOptimizer`.
- One static, null-by-default observer in the planner package hears every plan decision, and every plan built without the gate. In production it costs one volatile read per plan built (cache hits build none) and allocates nothing.
- Test code supplies the rest:
  - a harness that runs one query on both paths and compares the rows;
  - a shadow observer, switched on by a system property, that runs every read-only statement the optimizer accepts through the harness, and writes the census and the mismatches to a report.

**Tech Stack:** Java 21, JUnit 5 (`LauncherSessionListener`), AssertJ, Maven Surefire, the openCypher TCK Cucumber suite.

**Spec:** `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md` (Step 0).

**Issue:** open one sub-issue of #15593, "Step 0: both-paths equivalence harness and route census", milestone 27.1.1, before the first commit. One PR for this whole plan.

## Global Constraints

- One issue, one PR. A bug found on the way gets its own issue.
- No change in the rows any query returns, and no change to `EXPLAIN`/`PROFILE` output. Tasks 1-3 are refactors.
- No new allocation on the query hot path. The production cost of this plan is one volatile read of the observer per plan built, plus the enum constants.
- Shadow mode is test-only. It is enabled by the JVM system property `arcadedb.opencypher.shadow=true`, never by a `GlobalConfiguration` entry, and no production code reads that property.
- Code style (CLAUDE.md): `final` on parameters and locals, no braces around single statements, imports and no fully qualified names, AssertJ `assertThat(...)`, no Claude author tags, no `System.out` left behind.
- Tests: `@Tag("slow")` on any test that runs a whole suite. Never assert wall-clock time.
- Census tests follow the `census-tests` skill (`.claude/skills/census-tests/SKILL.md`): load it before Task 2's census test. Every census carries a "the scan still reaches X" assertion.

## Review Focus

1. **`LIMIT` or `SKIP` without `ORDER BY`.** Both paths may legitimately return different rows. Expected: only the row count is compared, and the comparison is reported as `COUNT_ONLY`, never as a mismatch. Pinned in Task 4 (`limitWithoutOrderByComparesCountOnly`).
2. **`ORDER BY` with ties.** Rows with equal sort keys may come out in a different order on each path. Expected: the multisets must agree. A difference in sequence alone is reported as `ORDER_ONLY`, apart from mismatches. `assertBothPathsAgree` fails on it, because pin tests pick tie-free data. Pinned in Task 4 (`orderOnlyDifferenceIsReportedApart`).
3. **Nodes, relationships and paths in rows.** Two paths load distinct Java objects for the same record. Expected: they are compared by RID (a path by the RID list of its elements), never by object identity. Pinned in Task 4 (`recordsCompareByIdentity`).
4. **Non-deterministic functions** (`rand()`, `randomUUID()`, `timestamp()`, `datetime()` with no argument, and the like). Expected: shadow mode skips the statement and counts it as `NONDETERMINISTIC`. It is not compared. Pinned in Task 5 (`nondeterministicStatementIsSkipped`).
5. **Re-entrancy.** Examples: a subquery body planned while the shadow observer is already running a comparison, and a nested `apoc.cypher.run`. Expected: the observer's own executions are neither compared again nor counted. Pinned in Task 5 (`shadowRunsDoNotRecurse`).

---

### Task 1: The gate names its reason (`LegacyRoute`)

**Files:**
- Create: `engine/src/main/java/com/arcadedb/query/opencypher/planner/LegacyRoute.java`
- Modify: `engine/src/main/java/com/arcadedb/query/opencypher/planner/CypherExecutionPlanner.java`
- Test: `engine/src/test/java/com/arcadedb/query/opencypher/planner/LegacyRouteTest.java`

**Interfaces:**
- Produces:
  - `public enum LegacyRoute`: one constant per `return false` of today's `shouldUseOptimizer()`, 22 in all. See the list in Step 3.
  - `LegacyRoute CypherExecutionPlanner.legacyRoute()`, package-private: null when the gate accepts the statement. It replaces `shouldUseOptimizer()`.

- [ ] **Step 1: Write the failing test.**
  - `LegacyRouteTest` is a parameterized test over `(query, expected LegacyRoute or null)`. It builds a small schema (`A`, `B` vertex types, `R`, `KNOWS` edge types) and parses each query with `Cypher25AntlrParser`, the way `OptimizerFailureTest.parse` does.
  - It asserts `assertThat(new CypherExecutionPlanner(db, statement, Map.of(), evaluator, query).legacyRoute()).isEqualTo(expected)`.
  - Rows (at least):
    - `"CREATE (:A)"` → `NO_MATCH`
    - `"MATCH (n) RETURN n"` → `UNLABELLED_ANCHOR`
    - `"MATCH (a:A) WITH a MATCH (a)-->(b) RETURN b"` → `MATCH_AFTER_NON_MATCH`
    - `"MATCH (a:A)-[r:KNOWS {since: 1}]->(b) RETURN b"` → `FIXED_LENGTH_RELATIONSHIP_FILTER`
    - `"MATCH (a:A) CALL { RETURN 1 AS x } RETURN a"` → `CALL_OR_FOREACH`
    - `"MATCH (a:A) OPTIONAL MATCH (a)-->(b) RETURN b"` → `OPTIONAL_MATCH`
    - `"MATCH (a:A:B) RETURN a"` → `LABEL_CONJUNCTION`
    - `"MATCH p = (a:A)-[:R]->(b) RETURN p"` → `PATH_VARIABLE`
    - `"MATCH p = shortestPath((a:A)-[:R*]->(b:B)) RETURN p"` → `SHORTEST_PATH`
    - `"MATCH (a:A)-[:R]->(b:B) RETURN a, b"` → `null`
  - Add one row for each remaining constant whose trigger can be written as a query.

- [ ] **Step 2: Run it to see it fail.**
  - Run: `cd engine && mvn -o test -Dtest=LegacyRouteTest`
  - Expected: compilation failure. `LegacyRoute` and `legacyRoute()` do not exist.

- [ ] **Step 3: Implement.**
  - Turn `shouldUseOptimizer()` into `legacyRoute()`: every `return false` returns its constant, and `return true` returns null. `buildExecutionPlan` tests `legacyRoute() == null`.
  - Names for the branches the spec counted, by the gate line at `037c72f631`:

    | Line | Constant |
    |---|---|
    | 167 | `NO_MATCH` |
    | 211 | `DISCONNECTED_MULTI_HOP` |
    | 243 and 259 | `REPEATED_RELATIONSHIP_VARIABLE` (one constant each if the two conditions differ) |
    | 265 | `OPTIONAL_MATCH` |
    | 279 | `SHORTEST_PATH` |
    | 287 | `PATH_VARIABLE` |
    | 303 | `QUANTIFIED_PATH` |
    | 305 | `RELATIONSHIP_PROPERTIES_PARAMETER` |
    | 307 | `FIXED_LENGTH_RELATIONSHIP_FILTER` |
    | 315 | `NODE_WHERE_OR_DYNAMIC_LABELS` |
    | 324 | `UNLABELLED_ANCHOR` |
    | 339 | `LABEL_CONJUNCTION` |
    | 376 | `WRITE_BEFORE_ROW_SOURCE` |
    | 378 | `MATCH_AFTER_NON_MATCH` |
    | 383 | `CALL_OR_FOREACH` |
    | 408 | `OTHER_CLAUSE` |

    The rest (lines 181, 219, 271, 349, 351) get a name read from their condition.
  - Each constant carries a one-line Javadoc giving the shape it stands for. The Javadoc of the enum says that a constant is deleted by the PR that moves its shape to the optimizer.

- [ ] **Step 4: Run it to see it pass, then run the planner tests.**
  - Run: `cd engine && mvn -o test -Dtest='LegacyRouteTest,OptimizerFailureTest,ReadOnlyPlanningTest'`
  - Expected: all green.

- [ ] **Step 5: Commit.** Message: `refactor(#<sub-issue>): the openCypher optimizer gate names why a statement takes the legacy path`

### Task 2: The optimizer names why it has no plan (`OptimizerDecline`)

**Files:**
- Create: `engine/src/main/java/com/arcadedb/query/opencypher/optimizer/OptimizerDecline.java`
- Modify: `engine/src/main/java/com/arcadedb/query/opencypher/optimizer/CypherOptimizer.java`
- Test: `engine/src/test/java/com/arcadedb/query/opencypher/optimizer/OptimizerDeclineTest.java`
- Test: `engine/src/test/java/com/arcadedb/query/opencypher/optimizer/OptimizerDeclineCensusTest.java`

**Interfaces:**
- Produces:
  - `public enum OptimizerDecline`: one constant per `return null` of `CypherOptimizer` whose null becomes the result of `optimize()`.
  - `public OptimizerDecline CypherOptimizer.getDecline()`: null after `optimize()` returned a plan; set before every null return.
  - `private PhysicalPlan decline(final OptimizerDecline reason)`: sets the field and returns null.

- [ ] **Step 1: Write the failing tests.**
  - **`OptimizerDeclineTest`** runs `new CypherOptimizer(db, statement, Map.of())` on queries the gate accepts. For each, it asserts that `optimize()` is null and that `getDecline()` is the expected constant. At least:
    - `"MATCH (a)<-[:R]-(b)<-[:R]-(c) RETURN a, b, c"`, a sample from the spec's `OPTIMIZE_NULL` row;
    - one label-disjunction case on a node that is not the anchor (#6482).

    It also asserts that `getDecline()` is null when `"MATCH (a:A)-[:R]->(b:B) RETURN a"` gets a plan.
  - **`OptimizerDeclineCensusTest`**: load the `census-tests` skill first. Enumerate, from the compiled `CypherOptimizer` class, every method that returns `PhysicalPlan`, and assert that none returns a literal null except through `decline(...)`. Use the census module's `CompiledClasses`/`CallOperands`, as the skill describes. Required assertion: "the scan still reaches `buildPhysicalPlan`".

- [ ] **Step 2: Run them to see them fail.**
  - Run: `cd engine && mvn -o test -Dtest='OptimizerDeclineTest,OptimizerDeclineCensusTest'`
  - Expected: compilation failure.

- [ ] **Step 3: Implement.**
  - Replace each of the 46 `return null`s that ends in `optimize()`'s result with `return decline(OptimizerDecline.<NAME>)`. Name each constant after the condition above it.
  - A `return null` inside a helper whose null does not reach `optimize()`'s result stays as it is. List those helpers in the census test's allow-list, with the reason.
  - Reset the field at the start of `optimize()`.

- [ ] **Step 4: Run them to see them pass, then run the optimizer tests.**
  - Run: `cd engine && mvn -o test -Dtest='OptimizerDecline*,com.arcadedb.query.opencypher.optimizer.**'`
  - Expected: all green.

- [ ] **Step 5: Commit.** Message: `refactor(#<sub-issue>): the openCypher optimizer names why it has no plan`

### Task 3: The planning observer

**Files:**
- Create: `engine/src/main/java/com/arcadedb/query/opencypher/planner/CypherPlanningObserver.java`
- Create: `engine/src/main/java/com/arcadedb/query/opencypher/planner/GatelessPlan.java`
- Modify: `CypherExecutionPlanner.java` (`buildExecutionPlan`, `createUnionExecutionPlan`)
- Modify, at each site that builds a `CypherExecutionPlan` without the gate:
  - `ast/CorrelatedSubqueryRunner.java:139`
  - `executor/steps/SubqueryStep.java:1050`
  - `executor/CypherExecutionPlan.java`: lines 853, 2364, 2409, and `executeWithSeedRows`
- Test: `engine/src/test/java/com/arcadedb/query/opencypher/planner/CypherPlanningObserverTest.java`

**Interfaces:**
- Produces:
  - `public interface CypherPlanningObserver`, with:
    - `void routed(DatabaseInternal database, CypherStatement statement, Map<String, Object> parameters, String queryText, LegacyRoute route, OptimizerDecline decline, PhysicalPlan physicalPlan)`. Both `route` and `decline` are null when the optimizer planned it.
    - `void plannedWithoutGate(GatelessPlan site, CypherStatement statement)`.
  - `static void CypherPlanningObserver.install(CypherPlanningObserver observer)`, and `static CypherPlanningObserver installed()`, backed by one `static volatile` field. Null by default.
  - `public enum GatelessPlan { CALL_SUBQUERY_BODY, EXISTS_COUNT_COLLECT_BODY, UNION_BRANCH, SEEDED_UNION_BRANCH, FOLDED_COUNT, DISCONNECTED_COUNT_PART, SEEDED_EXECUTION }`.
  - `optimize()` stays `protected` and overridable. Task 4 relies on it.

- [ ] **Step 1: Write the failing test.** `CypherPlanningObserverTest` installs a recording observer in `@BeforeEach` and uninstalls it in `@AfterEach`.
  - `db.query("opencypher", "MATCH (a:A)-[:R]->(b:B) RETURN a")` records one `routed` with `route == null`, `decline == null` and `physicalPlan != null`.
  - `"MATCH (n) RETURN n"` records `routed` with `UNLABELLED_ANCHOR`.
  - `"MATCH (a:A) CALL { WITH a MATCH (a)-->(b) RETURN b } RETURN b"` records `plannedWithoutGate(CALL_SUBQUERY_BODY, ...)`.
  - `"MATCH (a:A) WHERE EXISTS { MATCH (a)-->() } RETURN a"` records `EXISTS_COUNT_COLLECT_BODY`.
  - `"MATCH (a:A) RETURN a UNION MATCH (b:B) RETURN b"` records `UNION_BRANCH` once per branch.
  - With no observer installed, the same queries return the same rows. This guards against the hook changing behavior.

- [ ] **Step 2: Run it to see it fail.**
  - Run: `cd engine && mvn -o test -Dtest=CypherPlanningObserverTest`
  - Expected: compilation failure.

- [ ] **Step 3: Implement.**
  - At the end of `buildExecutionPlan`, read `installed()` once into a local and call `routed` when it is non-null. Keep the `LegacyRoute` from the gate and the `OptimizerDecline` from the optimizer: `optimize()` returns the plan, so take the decline from the `CypherOptimizer` instance through a field the planner keeps.
  - At each gateless site, do the same null-checked call with its `GatelessPlan` constant.
  - Javadoc on the interface: it is for tests and diagnosis, it is not an API, and nothing in production installs it.

- [ ] **Step 4: Run it to see it pass, then run the openCypher tests.**
  - Run: `cd engine && mvn -o test -Dtest='com.arcadedb.query.opencypher.**' -DexcludedGroups=benchmark,slow`
  - Expected: all green.

- [ ] **Step 5: Commit.** Message: `feat(#<sub-issue>): a test-only observer hears every openCypher plan decision`

### Task 4: The both-paths harness

**Files:**
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/paths/BothPaths.java`
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/paths/RowComparison.java`
- Test: `engine/src/test/java/com/arcadedb/query/opencypher/paths/RowComparisonTest.java`
- Test: `engine/src/test/java/com/arcadedb/query/opencypher/paths/BothPathsTest.java`

**Interfaces:**
- Consumes: `CypherExecutionPlanner.optimize()` (protected) and `CypherStatement.isReadOnly()`.
- Produces:
  - `public enum Verdict { AGREE, COUNT_ONLY, ORDER_ONLY, MISMATCH, OPTIMIZER_FAILED, LEGACY_FAILED, NOT_OPTIMIZED }`
  - `public record Outcome(Verdict verdict, String detail)`
  - `public static Outcome BothPaths.compare(DatabaseInternal db, String query, Map<String, Object> params)`. It parses the query, then runs it twice:
    - once with a planner subclass whose `optimize()` returns null (the legacy path);
    - once with the normal planner.

    Both runs build the plan with `createExecutionPlan(...)` and execute it in the caller's transaction. It returns `NOT_OPTIMIZED` when the normal planner produced no physical plan.
  - `public static void BothPaths.assertBothPathsAgree(Database db, String query, Map<String, Object> params)`: asserts the verdict is `AGREE` or `COUNT_ONLY`, with the detail in the failure message.
  - `static Outcome RowComparison.compare(List<Map<String, Object>> legacy, List<Map<String, Object>> optimized, boolean ordered, boolean countOnly)`.
  - Normalization, applied to each value before comparing:
    - a `Document` becomes its RID;
    - a path becomes the list of its elements' RIDs;
    - lists and maps are normalized recursively;
    - numbers compare by `equals` after normalization. A `Double` NaN equals NaN.
  - Mode, read from the AST:
    - `ordered` when the last `RETURN` has `ORDER BY`;
    - `countOnly` when it has `SKIP` or `LIMIT` and no `ORDER BY`.

- [ ] **Step 1: Write the failing tests.**
  - **`RowComparisonTest`**, one assertion each:
    - `multisetIgnoresOrder`: [{x:1},{x:2}] against [{x:2},{x:1}], unordered → `AGREE`.
    - `multisetCountsDuplicates`: [{x:1},{x:1}] against [{x:1}] → `MISMATCH`.
    - `orderOnlyDifferenceIsReportedApart`: the same rows reversed, ordered → `ORDER_ONLY`.
    - `limitWithoutOrderByComparesCountOnly`: [{x:1}] against [{x:2}], countOnly → `COUNT_ONLY`. Two rows against one → `MISMATCH`.
    - `recordsCompareByIdentity`: two distinct loaded instances of one vertex compare equal; two different vertices do not.
    - `nanEqualsNan`.
  - **`BothPathsTest`** (on a small graph: `A`-`R`->`B`, 20 vertices):
    - `agreesOnASimpleExpand`: `assertBothPathsAgree(db, "MATCH (a:A)-[:R]->(b:B) RETURN a, b", Map.of())` passes.
    - `reportsNotOptimized`: `compare(db, "MATCH (n) RETURN n", Map.of())` gives `NOT_OPTIMIZED`. This proves the harness does not pass a query that never reached the optimizer.
    - `catchesADifference`: a test subclass of the harness whose optimized run is fed a planner answering a different query (`... WHERE a.id < 5`) gives `MISMATCH`. This proves the comparison can fail.

- [ ] **Step 2: Run them to see them fail.**
  - Run: `cd engine && mvn -o test -Dtest='RowComparisonTest,BothPathsTest'`
  - Expected: compilation failure.

- [ ] **Step 3: Implement `RowComparison` and `BothPaths`.** Build the planner and the configuration the way `OptimizerFailureTest` does. Turn the `ResultSet` rows into maps with `Result.toMap()` before normalizing.

- [ ] **Step 4: Run them to see them pass.**
  - Run: `cd engine && mvn -o test -Dtest='RowComparisonTest,BothPathsTest'`
  - Expected: all green.

- [ ] **Step 5: Commit.** Message: `test(#<sub-issue>): a harness runs an openCypher query on both paths and compares the rows`

### Task 5: Shadow mode and the census report

**Files:**
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/paths/ShadowObserver.java`
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/paths/ShadowSessionListener.java`
- Create: `engine/src/test/resources/META-INF/services/org.junit.platform.launcher.LauncherSessionListener`, containing `com.arcadedb.query.opencypher.paths.ShadowSessionListener`
- Test: `engine/src/test/java/com/arcadedb/query/opencypher/paths/ShadowObserverTest.java`

**Interfaces:**
- Consumes: `CypherPlanningObserver.install`, `BothPaths.compare`, `LegacyRoute`, `OptimizerDecline` and `GatelessPlan`.
- Produces:
  - `ShadowObserver implements CypherPlanningObserver`. It keeps:
    - one `LongAdder` per census key, with keys `ROUTE:<LegacyRoute>`, `DECLINE:<OptimizerDecline>`, `GATELESS:<GatelessPlan>` and `OPTIMIZER`;
    - up to 5 sample queries per key;
    - one `LongAdder` per `Verdict`, plus `NONDETERMINISTIC` and `WRITE_SKIPPED`;
    - the query text of every `MISMATCH`, `ORDER_ONLY`, `OPTIMIZER_FAILED` and `LEGACY_FAILED`, deduplicated.
  - `void ShadowObserver.writeReport(Path file)`: a TSV file with one section per block above, each headed by a `# <section>` line.
  - `ShadowSessionListener.launcherSessionOpened`: when `Boolean.getBoolean("arcadedb.opencypher.shadow")`, installs a `ShadowObserver`. `launcherSessionClosed` writes `target/opencypher-shadow/report-<pid>.tsv`.

- [ ] **Step 1: Write the failing test.** `ShadowObserverTest` installs a `ShadowObserver` directly, with no system property.
  - `countsRoutes`: after `MATCH (n) RETURN n` and `MATCH (a:A)-[:R]->(b:B) RETURN a`, the counts of `ROUTE:UNLABELLED_ANCHOR` and of `OPTIMIZER` are 1 each.
  - `comparesAcceptedReadOnlyStatements`: after `MATCH (a:A)-[:R]->(b:B) RETURN a`, `AGREE` is 1.
  - `skipsWrites`: after `MATCH (a:A) SET a.x = 1`, `WRITE_SKIPPED` is 1 and no comparison runs.
  - `nondeterministicStatementIsSkipped`: after `MATCH (a:A) RETURN a, rand() AS r`, `NONDETERMINISTIC` is 1.
  - `shadowRunsDoNotRecurse`: after one `MATCH (a:A) WHERE EXISTS { MATCH (a)-->() } RETURN a`, `GATELESS:EXISTS_COUNT_COLLECT_BODY` counts the caller's statement only. Without the guard, the observer's own two executions would raise it to 3.
  - `reportHasEverySection`: `writeReport` produces the `# routes`, `# verdicts` and `# mismatches` headers.

- [ ] **Step 2: Run it to see it fail.**
  - Run: `cd engine && mvn -o test -Dtest=ShadowObserverTest`
  - Expected: compilation failure.

- [ ] **Step 3: Implement.**
  - **Re-entrancy guard.** One `ThreadLocal<Boolean>` is set while the observer runs `BothPaths.compare`. While it is set, both callbacks return at once.
  - **What gets compared.** Only when `physicalPlan != null`, `statement.isReadOnly()` holds, and the query text matches none of the non-deterministic function names (`rand(`, `randomUUID(`, `timestamp(`, `datetime()`, `date()`, `time()`, `localdatetime()`, `localtime()`, case-insensitive).
  - **Failures.** An exception from either path is a verdict, never a test failure: shadow mode must not change which tests pass.

- [ ] **Step 4: Run it to see it pass.**
  - Run: `cd engine && mvn -o test -Dtest=ShadowObserverTest`
  - Expected: all green.

- [ ] **Step 5: Commit.** Message: `test(#<sub-issue>): shadow mode compares both openCypher paths across a whole test run and writes the route census`

### Task 6: The first census, and its issues

No production code. This task produces the numbers the next steps are ordered by.

- [ ] **Step 1: Run the engine openCypher tests in shadow mode.**
  - Run: `cd engine && mvn -o test -Dtest='com.arcadedb.query.opencypher.**' -DexcludedGroups=benchmark -Darcadedb.opencypher.shadow=true`
  - Expected: the same pass/fail result as without the property, and a `target/opencypher-shadow/report-*.tsv`.
  - If a test fails only with the property set, that is a bug of the shadow observer. Fix it in Task 5's files first.

- [ ] **Step 2: Run the TCK in shadow mode.**
  - Run: `cd engine && mvn -o test -Dsurefire.includes='**/OpenCypherTCKSuite.java' -Darcadedb.opencypher.shadow=true`
  - Expected: the same scenario counts as a run without the property.

- [ ] **Step 3: File one issue per distinct mismatch or failure on a shape the optimizer already serves.**
  - Each issue goes under #15593, milestone 27.1.1. It gives the query, both row sets, and the verdict.
  - Also check whether the optimizer failures the spec's census saw (`MATCH (p:Secret {id: $v})` in `CypherIndexSeekAclTest`, under strict mode) are a test that disables strict mode on purpose. If they are not, file an issue for them.

- [ ] **Step 4: Put the census into the PR body.** Do not commit the report. Include:
  - the route, decline and gateless counts, ranked, for both runs;
  - the verdict counts;
  - the issues filed.

  Add the command lines of Steps 1-2 to the class Javadoc of `ShadowSessionListener`, so the census can be re-run after each tier.

- [ ] **Step 5: Commit any Javadoc change.** Message: `docs(#<sub-issue>): how to re-run the openCypher route census`

## After this plan

The PR body carries the census. The next plan is Tier 1, item 1 (unlabelled anchors together with the `OPTIMIZE_NULL` declines that census attributes to them), ordered by the numbers Task 6 produced.
