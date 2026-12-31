# WAL Apply Listeners Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `TransactionManager` applies WAL pages without knowing any concrete index or time-series class (#15587).

**Architecture:** A component may return a `PageApplyListener`; the default is none. `TransactionManager` resolves the
listener of each page it applies, keeps all per-entry state itself, and calls the listeners in a declared order. The four
component classes checked today return a listener that forwards to the methods they already have.

**Tech Stack:** Java, JUnit 5, AssertJ.

**Spec:** `docs/superpowers/specs/2026-12-15-engine-architecture-phases-design.md`, section 1.1

## Global Constraints

- Observable behavior does not change. A bug found on the way gets its own issue.
- The mutable and compacted files of one vector index share one listener, so their pages are decoded together.
- Only pages of the mutable file cause "apply started": a compaction adds and removes no vector.
- Nothing is marked when a database replays its own WAL while opening.
- If collecting the listeners throws, none is left marked.
- Posting logs are notified before vector indexes, and both before the dictionary reload.
- A vector component without a main index still logs its warning, once per applied page, not while marks are collected.
- An entry that touches no listening component allocates nothing.
- Page images are kept until the end of the entry only for listeners that ask for them (vector), as today.
- In `LSMVectorIndex` no method is moved, renamed or reformatted.
- The `LocalBucket` record counters, the full-text corpus counters and the columnar marks stay in `TransactionManager`.

## Review Focus

- An entry that fails after its first page (version gap): marks are ended, `entryApplied` is not called.
- An entry with pages of both files of one index, interleaved with record pages: one `entryApplied`, with all its pages.
- A page skipped as older than the database: no `pageApplied`, and it is not among the pages of `entryApplied`.
- A page rewritten at its same version: `pageApplied` says so, which is what drops a stale time-series tag summary.
- A component dropped from the schema while its file still exists: skipped, no error.

---

### Task 1: The listener contract in `TransactionManager`

Adds the interface and the dispatch beside the existing checks, proved with a recording component. Nothing in production
returns a listener yet.

**Files:**
- Create: `engine/src/main/java/com/arcadedb/engine/PageApplyListener.java`
- Modify: `engine/src/main/java/com/arcadedb/engine/Component.java`, `.../engine/TransactionManager.java`
- Test: `engine/src/test/java/com/arcadedb/engine/PageApplyListenerTest.java`

**Interfaces:**
- Produces, on `PageApplyListener`:

| Method | Default | Called |
|---|---|---|
| `void replicatedApplyStarted()` | no-op | before the first page is written; never for the database's own WAL replay |
| `void pageApplied(MutablePage page, boolean sameVersion)` | no-op | after the page is written and published |
| `boolean needsAppliedPages()` | `false` | whether `entryApplied` receives the pages |
| `void entryApplied(List<MutablePage> pages, boolean recovery)` | no-op | once, after the last page; an empty list when pages are not asked for |
| `int applyOrder()` | `0` | lower first in `entryApplied`; equal values in the order first met |
| `void replicatedApplyConcluded()` | no-op | after the last page is published, also when the apply fails; pairs each start |

- Produces, on `Component`: `PageApplyListener getPageApplyListener()` (default `null`) and
  `boolean announcesPageApply()` (default `false`): whether a page of this component causes the start and concluded calls.
- The start and concluded methods keep the names `LSMVectorIndex` already uses, so it needs no rename. Their Javadoc says
  they must not throw.

- [ ] **Step 1: Write the failing tests.** The fixture registers a `PaginatedComponent` subclass per file with
  `LocalSchema.registerFile`, whose listener appends each call to a shared list, and builds `WALTransaction`s by hand as
  `ApplyChangesPartialReplayTest` does.
  - `callsComeInOrder`: two pages give `started, page 0, page 1, entry, concluded`.
  - `twoFilesOfOneListenerAreOneEntry`: one start, one `entryApplied` holding both pages.
  - `aFileThatDoesNotAnnounceCausesNoStart`: page and entry calls only.
  - `aFailedApplyConcludesAndDeliversNoEntry`: `WALVersionGapException`; `concluded` recorded, `entryApplied` not.
  - `aLookupThatThrowsLeavesNothingStarted`: the second component's `getPageApplyListener()` throws; no start recorded.
  - `listenersAreCalledInTheirOrder`: the listener of the first page has order 1, the second 0; the second goes first.
  - `pagesAreGivenOnlyToTheListenersThatAskForThem`
  - `aSupersededPageIsNotReported` and `aPageAtItsSameVersionIsReportedAsSuch`
- [ ] **Step 2: Run, verify it fails** to compile for the missing types.
  Run: `mvn -o -q -pl engine -am test -Dtest=PageApplyListenerTest -Dsurefire.failIfNoSpecifiedTests=false`
- [ ] **Step 3: Implement.** In `TransactionManager`:
  - `PageApplyListener[] announceApply(WALTransaction tx)`: the body of `markVectorIndexesApplying`, asking
    `announcesPageApply()` first and then the listener. The starts are called only after every listener is collected.
  - `applyChangesPages`: after `updatePageCount`, call `pageApplied` and record the listener in a list created on first use
    and kept in call order. Each entry of the list is a private `AppliedListener` (listener, pages or `null`), found by identity.
  - The `entryApplied` calls go where the posting and vector calls are today: after the counter folds, before the dictionary reload.
- [ ] **Step 4: Run again.** Expected: all pass.

### Task 2: Move the four components onto it and delete the checks

**Files:**
- Modify: `TransactionManager.java`, `TimeSeriesBucket.java`, `SparsePostingLog.java`, `LSMVectorIndex.java`,
  `LSMVectorIndexMutable.java`, `LSMVectorIndexCompacted.java`
- Test: `engine/src/test/java/com/arcadedb/engine/ReplicatedApplyVectorRecordVisibilityTest.java`

| Component | Listener | Forwards to |
|---|---|---|
| `TimeSeriesBucket` | itself | `pageApplied`, when at the same version: `invalidatePageTagSummary` |
| `SparsePostingLog` | itself, order 0 | `entryApplied`: `onPagesApplied()` |
| `LSMVectorIndexMutable` | its main index; `null` with today's warning when it has none | `announcesPageApply()` is `mainIndex != null` |
| `LSMVectorIndexCompacted` | its main index, or `null` without a warning | never announces |
| `LSMVectorIndex` | order 1, needs pages | `entryApplied`: `applyReplicatedPageUpdates(pages, !recovery)` |

- [ ] **Step 1: Pin the missing behavior on the old code.** In `ReplicatedApplyVectorRecordVisibilityTest`, add
  `anApplyThatSucceedsIsNoLongerInFlight`: in flight during an insert entry, not after it. Today only the failing case is
  checked. Expected: PASS before the change.
- [ ] **Step 2: Move the components and remove** the `instanceof` chain, `markVectorIndexesApplying`,
  `addAppliedVectorPage` and the five imports.
- [ ] **Step 3: Check the result.**
  Run: `grep -nE "index\.vector|index\.sparsevector|engine\.timeseries|LSMVector|SparsePostingLog|TimeSeriesBucket" engine/src/main/java/com/arcadedb/engine/TransactionManager.java`
  Expected: no import and no code; comments that still name a class are reworded.
- [ ] **Step 4: Prove the tests notice a mistake.** Temporarily swap the two orders, drop the concluded call, and report
  `sameVersion` as `false`, one at a time. Expected: a test fails each time. Restore after each.
- [ ] **Step 5: Run the affected tests**, slow and vector lanes included:
  - `engine`: `com.arcadedb.engine.**`, `com.arcadedb.index.**`, `com.arcadedb.database.*Recovery*`, `com.arcadedb.function.sql.vector.*`
  - `census`
  - `ha-raft` with `-DskipITs=false`: the vector, sparse-vector, time-series, full-text counter, compaction and `RaftReplication*` tests

### Task 3: Design document and HA chaos run

- [ ] **Step 1: Update the design document** to the decisions of 2026-12-17: everything in 27.1.1; #14312, #13954 and
  #14413 parked and no longer blockers; the matching failure criterion removed; phase 3 starts after 1.1 and 2.2.
- [ ] **Step 2: Run the chaos harness** (`HaChaosIT`) on an image built from this branch, for 30 minutes. Its workload
  names no vector index, so it covers the generic apply path; the vector part is covered by the `ha-raft` tests above.
  Expected: PASS. If it cannot run on this machine, the PR says so and it runs through `ha-chaos-tests.yml` before the merge.

Commit and PR only once the maintainer asks for them.

## Accepted cost

An entry with time-series pages now allocates one small list and one small object per bucket, which it did not before. Entries that touch no listening
component still allocate nothing.
