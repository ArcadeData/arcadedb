# Report Cypher optimizer failures: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A failure inside the Cypher optimizer shows up in the log, in a counter, in `EXPLAIN`/`PROFILE` and as a failing engine test, while users keep getting their results.

**Architecture:** `CypherExecutionPlanner` keeps its fallback, but hands the exception to a small JVM-wide recorder and to the `CypherExecutionPlan` it builds. A JVM setting makes the planner rethrow instead; Surefire turns it on for the engine tests.

**Tech Stack:** Java, JUnit 5, AssertJ, Micrometer (server module only). No new dependency.

**Spec:** `docs/superpowers/specs/2026-12-15-engine-architecture-phases-design.md`, section 0.1. **Issue:** #15585

## Global Constraints

- The fallback stays: a query that works today keeps working when strict mode is off.
- WARNING at most once per 60 s; the counter ticks on every failure.
- Never log parameter values.
- Strict mode is off by default and on for the engine tests and the openCypher TCK.
- Nothing is added to the path of a query whose optimization succeeds.
- Do not commit: the maintainer commits after review. Each task ends with its tests green and the changes left in the worktree.
- Work in a new worktree from `origin/main`, branch `fix/15585-cypher-optimizer-failures`.

## Review Focus

1. The optimizer fails on one branch of a `UNION`: `EXPLAIN` names that branch, and the other branch is described as usual (Task 2).
2. The optimizer fails on a query the count push-down answers: `EXPLAIN` still reports the failure (Task 2).
3. The query text is missing (bulk text, write retry) or carries an internal plan-cache prefix: the log line has no `null`, no NUL character and no prefix (Task 1).
4. A test calls `GlobalConfiguration.resetAll()`: strict mode stays on for the tests after it (Task 3).
5. The failing query runs repeatedly: the counter grows each time and the log does not (Task 1).

## Files

| File | Change |
|---|---|
| `engine/.../query/opencypher/planner/OptimizerFailures.java` | Create: counter and throttled warning |
| `engine/.../query/opencypher/planner/CypherExecutionPlanner.java` | Record or rethrow; receives the query text |
| `engine/.../query/opencypher/query/OpenCypherQueryEngine.java` | Pass the query text to the planner |
| `engine/.../query/opencypher/executor/CypherExecutionPlan.java` | Carry the failure; `EXPLAIN` and `PROFILE` text |
| `engine/.../GlobalConfiguration.java` | Strict-mode setting |
| `engine/pom.xml` | Turn strict mode on for Surefire |
| `server/.../server/monitor/EngineMetricsBinder.java` | Export the counter |
| `engine/src/test/.../query/opencypher/planner/OptimizerFailureTest.java` | Create: tests of tasks 1-3 |
| `engine/src/test/.../query/opencypher/planner/OptimizerStrictMode.java` | Create: test helper |
| `server/src/test/.../server/monitor/EngineMetricsBinderTest.java` | Extend |

`...` is `src/main/java/com/arcadedb` (or the `src/test` equivalent).

---

### Task 1: Record the failure

**Interfaces (produces):**

```java
public final class OptimizerFailures {
  public static void record(Exception failure, String queryText); // queryText may be null
  public static long getCount();
  static void resetThrottleForTest();
}
// CypherExecutionPlanner: new overload; the existing constructor delegates with a null text
public CypherExecutionPlanner(DatabaseInternal database, CypherStatement statement, Map<String, Object> parameters,
    ExpressionEvaluator expressionEvaluator, String queryText)
protected PhysicalPlan optimize()  // holds today's `new CypherOptimizer(...).optimize()`; tests override it to throw
```

- [ ] **Step 1: Write the failing tests** in `OptimizerFailureTest`. The class creates a database with a vertex type `Person` and two
  records, parses with `Cypher25AntlrParser`, and uses a planner subclass whose `optimize()` throws `IllegalStateException("boom")`.
  Capture log lines as `DatabaseAsyncOnErrorCallbackLoggingTest` does, and restore the logger afterwards.

```java
aFailedOptimizationStillAnswers:            rows of "MATCH (p:Person) RETURN p.name" -> hasSize(2)
everyFailureIsCounted:                      3 plans -> getCount() grew by 3
repeatedFailuresWarnOnce:                   3 plans -> exactly 1 WARNING, containing "IllegalStateException" and the query text
parameterValuesAreNotLogged:                parameter value "s3cret" -> no captured line contains "s3cret"
aMissingQueryTextIsNotPrintedAsNull:        record(failure, null) -> message contains "(query text not available)", not "null"
aPlanCachePrefixIsRemoved:                  text "<prefix>\u0000MATCH (n) RETURN n" -> message contains "MATCH (n) RETURN n", no '\u0000', no prefix
aLongQueryIsCut:                            10,000-character text -> message shorter than 1,000 characters
aSuccessfulOptimizationRecordsNothing:      ordinary planner -> getCount() unchanged
```

- [ ] **Step 2: Run them and see them fail**

Run: `mvn -o -pl engine -am test -Dtest=OptimizerFailureTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation failure, `OptimizerFailures` does not exist.

- [ ] **Step 3: Implement.** Count with an `AtomicLong`. Throttle with a compare-and-set on the last warning time, as
  `DedicatedThreadPool` does for its saturation warning. Log the exception with its stack trace. Keep the text after the last
  `\u0000`, cut to 500 characters. In the planner, replace the silent `catch` with a call to `record`, and pass the text on to the
  planners of `UNION` branches. In `OpenCypherQueryEngine.planStatement`, pass `queryString` at both planner calls.

- [ ] **Step 4: Run the tests again.** Expected: PASS.

### Task 2: Say so in EXPLAIN and PROFILE

**Interfaces:**
- Consumes: the planner subclass of Task 1.
- Produces: `CypherExecutionPlan` gets a constructor overload with a last parameter `Exception optimizerFailure`, and
  `public Exception getOptimizerFailure()`. The other constructors pass null.

The exact line, in both outputs: `Optimizer failed: <simple class name of the exception>, see the log`

- [ ] **Step 1: Write the failing tests** in `OptimizerFailureTest`:

```java
explainNamesTheFailure:            contains "Optimizer failed: IllegalStateException, see the log"
                                   and "Using Traditional Execution (Non-Optimized)",
                                   doesNotContain "not yet supported by optimizer"
profileNamesTheFailure:            contains the same failure line
explainNamesTheFailingUnionBranch: optimize() throws only for the second branch -> the line appears exactly once, after "Branch 2:"
explainOfACountPushDownNamesTheFailure: "MATCH (p:Person) RETURN count(p)" -> contains "Using Count Push-Down" and the failure line
anUnsupportedPatternReadsAsBefore: ordinary planner, "OPTIONAL MATCH (p:Person) RETURN p" ->
                                   contains "Query pattern not yet supported by optimizer", doesNotContain "Optimizer failed"
```

- [ ] **Step 2: Run them.** Same command as Task 1. Expected: compilation failure on the new constructor.

- [ ] **Step 3: Implement.** In `explain()` the failure line replaces the "not yet supported" reason, and is also printed when the
  count push-down answers. `appendPlanDescription` prints it for a `UNION` branch. `buildProfilePlan` prints it, for the failed
  branches of a `UNION` too. The message of the exception stays in the log only.

- [ ] **Step 4: Run** `OptimizerFailureTest`, `CypherExplainProfileTest`, `CypherExplainTraditionalPlanTest` and
  `OpenCypherUnionCallProfileTest`. Expected: PASS.

### Task 3: Strict mode, on for the engine tests

**Interfaces (produces):**
- `GlobalConfiguration.OPENCYPHER_OPTIMIZER_STRICT`, key `arcadedb.opencypher.optimizerStrict`, `SCOPE.JVM`, Boolean, default `false`.
- Test helper `OptimizerStrictMode`, both methods returning an `AutoCloseable` whose `close()` restores the previous value:
  - `off()`: for tests of the fallback itself.
  - `knownFailure(int issue)`: also asserts on close that `OptimizerFailures.getCount()` grew, so the exemption must be removed once
    the bug is fixed. The calls to it are the list of known failures that can only shrink.

- [ ] **Step 1: Write the failing tests** in `OptimizerFailureTest`, and wrap the tests of tasks 1 and 2 in `off()`:

```java
strictModeRethrows:             setting true  -> createExecutionPlan throws the same IllegalStateException instance
strictModeSurvivesAReset:       after OPENCYPHER_OPTIMIZER_STRICT.reset() -> getValueAsBoolean() is true
engineTestsRunInStrictMode:     System.getProperty("arcadedb.opencypher.optimizerStrict") -> "true"
```

- [ ] **Step 2: Run them.** Expected: compilation failure on the new setting.

- [ ] **Step 3: Implement.** Declare the setting next to `OPENCYPHER_PLAN_CACHE`. Give it a not-set callback that reads the system
  property, as `arcadedb.fileSync` does, so `resetAll()` in one test does not switch strict mode off for the rest of the JVM. In the
  planner, rethrow before recording. In `engine/pom.xml`, add the property to the Surefire `systemPropertyVariables`, keeping those
  inherited from the parent (`mvn -o -pl engine help:effective-pom` must show both `pageSnapshotTrackOpeners` and the new one).

- [ ] **Step 4: Run** `OptimizerFailureTest` and `ConfigurationSettingsTest`. Expected: PASS.

- [ ] **Step 5: Find what strict mode uncovers.**

Run the TCK: `mvn -o -pl engine -am test "-Dsurefire.includes=**/*Suite.java"`
Run the openCypher tests: `mvn -o -pl engine -am test "-Dtest=com.arcadedb.query.opencypher.**" -Dsurefire.failIfNoSpecifiedTests=false`
Then the default lane: `mvn -o -pl engine -am test -DexcludedGroups=slow,benchmark,vector "-Dsurefire.includes=**/*Test.java"`

Expected: no failure caused by strict mode. `MaxMinFromIndexTest` and `MatchRootRegressionTest` were noted as failing or flaky on
`main` on 2026-12-14: compare any failure of theirs with `main` before blaming this change.

- [ ] **Step 6: Triage each strict-mode failure.** Do not fix optimizer bugs in this PR.
  - An exception that is the right answer to an invalid query: list it for the maintainer, with the query.
  - An optimizer bug: draft an issue for the maintainer to approve, and wrap the test in `knownFailure(<issue>)`.
  - A TCK scenario cannot be wrapped: stop and ask the maintainer.

### Task 4: Export the counter

**Interfaces:** Consumes `OptimizerFailures.getCount()`. Produces the Micrometer counter `arcadedb.cypher.optimizer.failures`.

- [ ] **Step 1: Write the failing test** `optimizerFailuresAreExported` in `EngineMetricsBinderTest`: bind to a
  `SimpleMeterRegistry`, call `OptimizerFailures.record(new IllegalStateException("boom"), "RETURN 1")`, and assert that the function
  counter's value grew by 1.
- [ ] **Step 2: Run it.** `mvn -o -pl server -am test -Dtest=EngineMetricsBinderTest -Dsurefire.failIfNoSpecifiedTests=false`.
  Expected: FAIL, meter not found.
- [ ] **Step 3: Implement** it as a `FunctionCounter` in `EngineMetricsBinder`, with a description, following the meters already there.
- [ ] **Step 4: Run it again, with `EngineMetricsExposedIT`** through Failsafe. Expected: PASS.

### Final check

- [ ] `git diff --check` is clean, and no debug output or tracking document is in the diff.
- [ ] Every "Done when" item of #15585 has a passing test named above.
- [ ] The PR description lists what Step 6 of Task 3 found, or says it found nothing.
