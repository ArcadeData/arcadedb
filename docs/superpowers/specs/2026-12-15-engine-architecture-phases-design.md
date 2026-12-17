# Engine architecture improvements: phased design

Date: 2026-12-15
Status: approved 2026-12-16, tracked by #15594; amended 2026-12-17: every phase in 27.1.1, the vector delta work parked
Scope: `engine` module, plus delegating methods in `server` and `ha-raft` and one test in `census`

Line numbers refer to `main` at `2c36c055c0` and will drift. Use the class and method names.

## Why

Core engine layers know about individual index types, and a few classes concentrate most of the risk. About 70% of the
commits of the last six months that touched `LSMVectorIndex` (240 of 340) and `TransactionContext` (169 of 239) mention a
fix. The purpose of this work is **fewer regressions**: a change to one index type should not need an edit in recovery,
commit or planner code.

The purpose was proposed during the design conversation and not contradicted; it was not stated by the maintainer.

## Goals

- A failure in the Cypher optimizer is visible in the log, in a counter, in `EXPLAIN` and in the tests.
- WAL apply and commit replay contain no checks for concrete index or time-series classes.
- Code that only needs the columnar manager or the recovery fence state does not cast to `LocalDatabase`.
- Idle time-series types and idle vector indexes hold no threads of their own.
- New package-layering violations fail the build.

## Non-goals

- No change to file formats, the WAL format, the Raft protocol, the wire protocols or public API.
- No new features and no performance work. Performance must not get worse.
- `LocalSchema`, `TransactionContext`, `LocalDatabase` and `LocalBucket` are not split. Reassess them after phase 1.
- Not every `LocalDatabase` cast is removed, only the two groups described in 1.3.

## What would make this a failure

- A refactoring PR that also changes behavior, so that a regression cannot be attributed.
- New abstractions sitting beside the old type checks instead of replacing them.

## Approaches considered

| Approach | Trade-off |
|---|---|
| **1. One ordered sequence, lowest risk first (chosen)** | Easy to track and each phase protects the next; the largest files improve last |
| 2. Three parallel tracks (storage/index, query, concurrency) | Faster with several people; more simultaneous change in recovery and transaction code |
| 3. Pilot on one index type, then repeat | Tests the interfaces early; old and new dispatch coexist for longer |

The maintainer chose approach 1, and chose to split `LSMVectorIndex` only **after** the vector work in flight lands.

On 2026-12-17 the maintainer moved every phase to 27.1.1 and parked the vector delta segments (#13954, #14413, PR #14312): a soak
showed 12% to 13.5% fewer operations with no clear heap gain. They no longer block the split, which starts from today's code.

## Rules for every issue

- One issue, one PR. Except for 0.1, a PR leaves observable behavior unchanged. A bug found on the way gets its own issue.
- Tests that pin the current behavior are written first and pass before the refactoring starts.
- No new allocation on the commit, WAL apply or query hot path when the feature concerned is not in use.
- After merge, the next nightly performance run shows no new regression attributed to the change.

## Phase 0: Guardrails (27.1.1, can start now)

### 0.1 Report Cypher optimizer failures

Today `CypherExecutionPlanner.buildExecutionPlan` catches every `Exception` from `CypherOptimizer.optimize()` and sets the
plan to null without logging. `EXPLAIN` then prints "Query pattern not yet supported by optimizer", which is wrong in this case.

Design:
- Keep the fallback: a query that works today keeps working.
- Log a WARNING with the exception and the query text, throttled like the pool saturation warnings (once per 60 s). Never
  log parameter values.
- Count the failures in a JVM-wide counter, exposed through the existing metrics.
- Carry the failure to `CypherExecutionPlan` so that `EXPLAIN` and `PROFILE` say the optimizer failed, with the exception class.
- Add a strict mode that rethrows, off by default and enabled for the engine tests and the openCypher TCK.
- Failures that strict mode uncovers are filed as separate issues. If there are too many to fix at once, strict mode keeps an
  explicit list of known failures that can only shrink.

Done when: a test that forces an optimizer exception sees the result, the log line, the counter and the `EXPLAIN` text; the
engine tests and the TCK pass in strict mode.

### 0.2 Package-layering census

A test in the `census` module that reads compiled classes through `CompiledClasses`, following the `census-tests` skill.

| Package | Must not depend on |
|---|---|
| `exception` | any engine package except `database.RID` and `database.Identifiable` |
| `utility` | `query`, `graph` |
| `serializer` | `query` |
| `engine` | `query`, `graph` |

Today's violations form an explicit list that can only shrink: a new dependency fails the test, and so does a listed one that
no longer exists. The census asserts that the scan still reaches each of the four packages. This issue moves no code.

Done when: the test passes on `main`, and a probe class with a forbidden dependency makes it fail.

## Phase 1: Boundaries (27.1.1)

1.1 and 1.2 do not wait for the vector work, but they touch `LSMVectorIndex`. Their edits there are limited to exposing existing
methods through the new interfaces: no method is moved, renamed or reformatted. If a vector PR is ready at the same time, it
merges first and the 1.1 or 1.2 PR rebases.

### 1.1 Let components react to applied WAL pages

Today `TransactionManager.applyChanges` checks for `SparsePostingLog`, `TimeSeriesBucket`, `LSMVectorIndexMutable` and
`LSMVectorIndexCompacted`, and `markVectorIndexesApplying` checks for the vector component again.

Design: a component may return an apply listener; the default is none. `TransactionManager` collects the distinct listeners
of an entry by identity and calls them. All per-entry state stays in `TransactionManager`, not in the listener. The calls are:

1. apply started, before the first page of the entry is written
2. page applied, with the page and whether it was rewritten at its same version
3. entry applied, once, with all the pages of that listener and whether this is recovery
4. apply concluded, after the last page is published, also when the apply fails

Behavior to preserve:
- The mutable and compacted files of one vector index share one listener, so their pages are decoded together.
- Only pages of the mutable file cause "apply started": a compaction adds and removes no vector.
- Nothing is marked when a database replays its own WAL while opening.
- If collecting the listeners throws, none is left marked.
- Posting logs are notified before vector indexes, and both before the dictionary reload.
- A vector component without a main index still logs its warning.
- An entry that touches no listening component allocates nothing.

The record counters of `LocalBucket` and the full-text corpus counters stay as they are.

Done when: `TransactionManager` imports nothing from `index.vector`, `index.sparsevector` or `engine.timeseries`, and the
recovery, replication, vector, sparse-vector and time-series tests pass, the HA chaos harness included.

### 1.2 Batch replay on the index interface

Today `TransactionIndexContext.commit` checks for `LSMVectorIndex` twice, to collect removals and additions for
`replayRemovalsAndBatch`.

Design: `IndexInternal` states whether it replays as a batch (default no) and gains a batch replay method taking the removed
RIDs, the keys and the RIDs to add. `TransactionIndexContext` keeps the generic part: merging lanes and choosing the last
write per RID.

Behavior to preserve:
- Removals and additions of one index are applied in one exclusive section (#13229).
- The last write per RID wins across all lanes of the same index, including lanes opened under a new name after a compaction.
- A RID whose last operation is a removal is not added back.

Done when: `TransactionIndexContext` does not import `LSMVectorIndex`, and the vector transaction tests pass.

### 1.3 Columnar manager and fence reads without a cast

19 call sites cast to `LocalDatabase` only to call `getColumnarIndexManager()`. Declare it on `DatabaseInternal`;
`ServerDatabase` and `RaftReplicatedDatabase` delegate. Sites that handle a missing manager today keep doing so.

Two sites in `TransactionContext` cast only to read `isFencedForRecovery()`, which `BasicDatabase` already declares and both
wrappers already delegate. They call it directly; no new method is needed. Casts that raise the fence (`fenceForRecovery`) or read
`getWriteRefusal()` stay: they act on the embedded instance on purpose, and widening them would add API to crash-recovery code.

Done when: no call site casts only for these two reads, and a test reaches the manager through each of the two wrappers.

## Phase 2: Threads (27.1.1)

### 2.1 Time-series shard threads

Today each `TimeSeriesEngine` owns a fixed pool of `shardCount` threads (up to 256 shards by default), which never time out.

Design: keep one pool per type, and let idle threads end after a timeout. A shared pool was rejected: callers hold compaction
locks while they wait for shard tasks, so sharing adds a deadlock risk, and closing a type relies on its own pool terminating.

Done when: a test shows that an idle type ends up with no shard threads and serves the next query correctly.

### 2.2 Vector inactivity timers

Today each vector index that arms an inactivity rebuild creates its own `Timer` thread.

Design: one JVM-wide scheduler, following `TransactionManager.HousekeepingScheduler`. The scheduler only triggers: the rebuild
itself runs on a rebuild thread, so a long build never delays the timers of other indexes. The JVM-wide rebuild permit, the
disarm rules and cancellation on close, drop and schema reload stay as they are. The graph-build `ForkJoinPool` is left alone.

Done when: many indexes with armed timers use only the scheduler's threads, and the vector rebuild tests pass.

## Phase 3: Split `LSMVectorIndex` (placeholder)

Starts when 1.1, 1.2 and 2.2 are merged. It gets its own design.

Expected order, one PR each: rebuild scheduling, graph building, quantization, delta buffer, search. The locks stay in the
main class until the end.

## Phase 4: Converge the Cypher execution paths (placeholder)

Starts when 0.1 has been in a release and its counter and strict mode show how reliable the optimizer is. It gets its own design.

Expected shape: one issue per query shape that `shouldUseOptimizer()` rejects today, starting with the most common, each proven
to return the same rows on both paths.

## Issues

The parent carries `parent-issue`; the others are its sub-issues. All carry `engine`.

| Ref | Issue | Title | Labels | Milestone | Blocked by |
|---|---|---|---|---|---|
| P | #15594 | Engine architecture: boundaries, threads and large classes | parent-issue, enhancement | none | |
| 0.1 | #15585 | openCypher: an optimizer failure is swallowed and EXPLAIN reports it as an unsupported pattern | bug, opencypher, observability | 27.1.1 | |
| 0.2 | #15586 | Census: engine packages must not gain new layering violations | enhancement | 27.1.1 | |
| 1.1 | #15587 | WAL apply: components react to applied pages instead of type checks in TransactionManager | enhancement, storage | 27.1.1 | |
| 1.2 | #15588 | Commit replay: batch replay on IndexInternal instead of LSMVectorIndex checks | enhancement, vector | 27.1.1 | |
| 1.3 | #15589 | Read the columnar index manager and the fence state without casting to LocalDatabase | enhancement, facets | 27.1.1 | |
| 2.1 | #15590 | Time-series: idle shard threads should end | enhancement, timeseries, concurrency | 27.1.1 | |
| 2.2 | #15591 | Vector: one shared scheduler for inactivity rebuilds | enhancement, vector, concurrency | 27.1.1 | |
| 3 | #15592 | Split LSMVectorIndex (design first) | enhancement, vector | 27.1.1 | 1.1, 1.2, 2.2 |
| 4 | #15593 | Converge the two openCypher execution paths (design first) | enhancement, opencypher | 27.1.1 | 0.1 released |

Each issue body is its section above plus the rules for every issue. Severity labels are left to the maintainer.

Found during the analysis and tracked separately, outside this parent: `AbstractTextFunction` and `SQLMethodNormalize` pass
`null` when they read `arcadedb.command.regexTimeout`, so they ignore a per-database value.

## Left to the builder

Names of the new methods and types, the idle timeout value, the name of the strict-mode setting, the exact log wording and the
choice of test classes.
