# Vector Inactivity Scheduler Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the `Timer` thread each vector index creates for its inactivity rebuild with one JVM-wide scheduler (issue #15591).

**Architecture:** A small holder class owns a `ScheduledThreadPoolExecutor` with 2 daemon threads, like `TransactionManager.HousekeepingScheduler`. A task that fires only decides. A large graph goes to the existing async rebuild thread. A small graph, which today is built on the timer thread, is built on a short-lived thread that starts only once the rebuild permit is held, so there are never more of these threads than permits (1 by default).

**Tech Stack:** Java 21, JUnit 5, AssertJ, Awaitility.

**Spec:** `docs/superpowers/specs/2026-12-15-engine-architecture-phases-design.md`, section 2.2

## Global Constraints

- Observable behavior unchanged: same window, same thresholds, same retry when the permit is busy, same log texts and levels.
- The JVM-wide rebuild permit, the disarm rules and cancellation on close, drop and schema reload stay as they are.
- The graph-build `ForkJoinPool` and `startAsyncGraphRebuild()` are left alone.
- No new allocation on the write path while a task is armed: a write stays one volatile store and one volatile read.
- In `LSMVectorIndex`, only the timer code changes. Nothing else is moved, renamed or reformatted (the split is #15592).
- `final` where possible, no braces around single statements, no fully qualified names, no Claude author.

## Review Focus

- **A write while the index's own small build runs.** Today the next task waits behind the build, on the same timer thread. With a shared scheduler it can fire during the build and, with more than one permit, start a second build of the same index. It must wait for the build to end, and be looked at right then, as today.
- **Close, drop or schema reload between the decision and the build.** The build thread must check again before building, and always give the permit back.
- **The build thread cannot start** (no native thread available). The permit and the running mark must be released, or every vector index of the JVM stops rebuilding.
- **An error in one index's task** must not stop the tasks of other indexes.
- **A cancelled task must leave the queue at once**, or a closed database stays in memory until its window ends.

---

### Task 1: The shared scheduler

**Files:**
- Create: `engine/src/main/java/com/arcadedb/index/vector/VectorInactivityScheduler.java`
- Modify: `engine/src/main/java/com/arcadedb/index/vector/LSMVectorIndex.java` (fields at ~744, `armInactivityRebuild` to `cancelInactivityRebuildTimer` at ~17674-17820, the comment in `releaseBackgroundResources`, imports)
- Modify: `engine/src/test/java/com/arcadedb/database/DatabaseLifecycleBackgroundThreadsTest.java`, `engine/src/test/java/com/arcadedb/schema/SchemaLoadTest.java`, `engine/src/test/java/com/arcadedb/schema/SchemaLoadConsistencyTest.java`
- Test: `engine/src/test/java/com/arcadedb/index/vector/VectorInactivitySchedulerTest.java`

**Interfaces:**
- Produces: `VectorInactivityScheduler` (package-private, final), `static ScheduledFuture<?> schedule(Runnable task, long delayMs)`, `static int queuedTasksForTesting()`. 2 daemon threads named `ArcadeDB Vector Inactivity-N`, created on first use (Holder idiom), remove-on-cancel, never shut down.
- Produces: `public boolean LSMVectorIndex.isInactivityRebuildArmed()`. Three existing test classes outside the package look for a thread named after the index. That thread no longer exists, so they ask this instead.

- [ ] **Step 1: Pin today's behavior.** On the old code, add `isInactivityRebuildArmed()` (`inactivityRebuildTask != null`) and change the three existing test classes to assert on it instead of on thread names. Keep every scenario: close, drop, full load, incremental refresh, kept instance, failed load, retired instance, dropped index, rebuilt index. Add to `VectorInactivitySchedulerTest` (`@Tag("vector")`, per-database window set through the database configuration):
  - `aSmallIndexIsRebuiltAfterItsWindow`: 50 vectors, window 500 ms; `graphRebuildCount` rises and `mutationsSinceRebuild` reaches 0 without a search.
  - `aBusyPermitIsRetriedAtTheNextWindow`: hold the permits with `acquireAllRebuildPermitsForTest()`, see no rebuild and the index armed again, release them, see the rebuild.
- [ ] **Step 2: Run them on the old code.** Expected: PASS.

Run: `mvn -o -q -pl engine -am test -Dtest='VectorInactivitySchedulerTest,DatabaseLifecycleBackgroundThreadsTest,SchemaLoadTest,SchemaLoadConsistencyTest' -Dsurefire.failIfNoSpecifiedTests=false`

- [ ] **Step 3: Write the failing tests.**
  - `manyArmedIndexesUseOnlyTheSchedulersThreads`: 20 indexes in one database, window 60 s, one write each. All 20 are armed, no live thread name starts with `VectorIndex-InactivityTimer-`, at most 2 start with `ArcadeDB Vector Inactivity-`, and all of those are daemon.
  - `closingTheDatabaseRemovesItsTasks`: `queuedTasksForTesting()` is back to its value from before the database was opened.
  - `aSmallBuildDoesNotRunOnTheScheduler`: the thread that builds is named `VectorIndex-InactivityRebuild-<index>`, read through a package-private test hook called right before the build, null by default.
  - `aSlowBuildDoesNotDelayAnotherIndex`: hold index A's build in the hook; a task scheduled directly for another owner still fires.
  - `aWriteDuringTheBuildDoesNotStartASecondOne`: hold the build in the hook, write to the same index, wait for a window. The hook was called once and the index is armed. Release the hook, and the late write is then rebuilt, without waiting for another window. The default single permit would hide the missing check, so the test adds a permit.
  - `anIndexRetiredBeforeTheBuildIsNotBuilt`: call `onSuperseded()` from the hook; no build runs and the permit is free afterwards.
  - `aTaskThatThrowsDoesNotStopTheOthers`: schedule one that throws, then one that counts down a latch.
- [ ] **Step 4: Run them.** Expected: the thread tests fail, because today there is one timer thread per index.
- [ ] **Step 5: Implement.**
  - `inactivityRebuildTask` becomes a `volatile ScheduledFuture<?>`. `inactivityTimer` and the `Timer`/`TimerTask` imports go away.
  - The task must be able to stand down only for itself, and the future does not exist yet while the task is created. Use a private `InactivityTask implements Runnable` holding its own future, assigned inside the instance monitor; `disarmInactivityRebuild(InactivityTask)` compares by identity, as today.
  - `armInactivityRebuild`: same checks in the same order, then `VectorInactivityScheduler.schedule`.
  - `cancelInactivityRebuildTimer`: `cancel(false)` and clear the field. Never interrupt: today's `Timer.cancel()` does not.
  - `runInactivityRebuild`: unchanged up to the choice between large and small. If this index's own small build is running, remember it, so that the build looks again as soon as it ends. Small: `tryAcquire`, as today, and on success set the running mark and start a daemon thread `VectorIndex-InactivityRebuild-<index>`. That thread checks `superseded` again, calls `buildGraphFromScratch()`, logs an error with today's text, and in `finally` clears the mark and releases the permit. If `start()` throws, release both on the spot and arm again for the window.
  - Correct the Javadoc and comments that speak of a timer thread per index, or of a build on the timer thread.
- [ ] **Step 6: Run the tests of Steps 1 and 3.** Expected: PASS.
- [ ] **Step 7: Break it on purpose, one change at a time,** and see a test fail each time: build on the scheduler thread; drop the running check; drop the second `superseded` check; turn off remove-on-cancel; leave the permit taken after a retired build.

### Task 2: Documents, wide run, PR

**Files:**
- Modify: `.claude/skills/engine-concurrency/SKILL.md` (pool table: one row for the scheduler, after `HousekeepingScheduler`)

- [ ] **Step 1: Add the row.** 2 daemon threads, JVM-wide, lazy. It only triggers. Not wired to Micrometer, for the same reason as the WAL housekeeping scheduler: its tasks take microseconds. Say that the small-graph build has a thread of its own, bounded by the rebuild permits.
- [ ] **Step 2: Run the wide set, slow and vector lanes included.** Expected: 0 failures.
  - `engine`: `com.arcadedb.index.vector.**`, `com.arcadedb.schema.**`, `DatabaseLifecycleBackgroundThreadsTest`, `com.arcadedb.graph.GraphBatch*Test`
  - `census`: all
  - `ha-raft`: the vector unit tests and ITs (`verify -DskipITs=false`), because a follower reloads its schema on every schema entry
- [ ] **Step 3: One fresh reviewer** on the whole branch, with the Review Focus above.
- [ ] **Step 4: Commit and open the PR** against `main`: `refactor(#15591): one scheduler for the inactivity rebuilds of every vector index`, milestone 27.1.1.

## Accepted differences

- The small-graph build runs on a thread named `VectorIndex-InactivityRebuild-<index>` instead of `VectorIndex-InactivityTimer-<index>`. Anyone filtering thread dumps by the old name sees the new one.
