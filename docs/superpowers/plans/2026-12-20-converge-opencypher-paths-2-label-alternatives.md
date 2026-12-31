# Converge the openCypher paths, Step 2: label alternatives on a reached node - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A pattern with label alternatives on a node reached by expansion, such as `MATCH (a:A)-[:R]->(b:B|C)`, runs on the optimizer path, returns the same rows, and is no slower.

**Architecture:** The expansion operators keep the labels of the node they reach as a small value, `TargetLabels`, instead of one label name. It answers "does this vertex, or this type, carry one of them" through `Labels`, as the step-based plan does. With that in place the optimizer has nothing left to decline, and the decline is deleted.

**Tech Stack:** Java 21, JUnit 5, AssertJ, the both-paths harness of #15724.

**Spec:** `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`, Tier 1 item 1, second paragraph.

**Issue:** #15731, sub-issue of #15593, milestone 27.1.1. One PR.

## What a throwaway spike showed

The change below without its estimates (Task 2, Step 5), over the openCypher suite in shadow mode (17,432 tests):

| | After #15730 | Spike |
|---|---|---|
| `OPTIMIZER` | 59,599 | 62,121 |
| `DECLINE:LABEL_DISJUNCTION_OFF_ANCHOR` | 2,534 | 0 |
| `MISMATCH` | 34 | 30, none on a moved statement |

- 20 tests failed in shadow mode. Run normally, their classes have 3 failures, all asserting the old route: `OptimizerDeclineTest`, `CypherPlanningObserverTest.hearsTheOptimizerDecline`, `CypherMatchPlanningRegressionTest.disjunctionOnTheExpandedNodeDoesNotUseTheOptimizerButStaysCorrect`.
- **No legacy fast path to port.** The index seeks of `MatchStepBuilder` and the count through a view of `ExpandPathStep` all require a single label.
- The spike measured no performance. Task 0 does.

## Scope

- In: `OptimizerDecline.LABEL_DISJUNCTION_OFF_ANCHOR` (2,534 statements).
- Out: `UNREPRESENTABLE_LABEL_SET` (12) and `LegacyRoute.LABEL_CONJUNCTION` (238), which are Tier 2; an index seek per row for a join side with alternatives, which neither path has.

## Global Constraints

- No change in the rows a query returns. Row order without `ORDER BY`, and `EXPLAIN`/`PROFILE` text, may change.
- A moved shape has no fallback: an optimizer failure on it is an error for the user.
- No operator wraps a legacy step. `Labels` stays the one place that knows what alternatives mean.
- No allocation per row for the label test, and no slowdown for a single label.
- Existing tests that assert rows, permissions or records read pass **unmodified**. Only an assertion on plan text, or on which path ran, may be rewritten. Each one changed is listed in the PR.
- One issue, one PR. A bug found on the way gets its own issue.
- CLAUDE.md style: `final` on parameters and locals, no braces on single statements, imports, AssertJ, never raw wall-clock assertions.

## Review Focus

1. **A vertex that satisfies two alternatives** (type `BC` extends `B, C`, or a composite `B~C`). It is one row, not two, on every operator. Pinned in Task 0 (`aVertexOfTwoAlternativesIsOneRow`) and, for the bucket table of the fused chain, in Task 1.
2. **An alternative with no type in the schema, or one created after the plan is cached.** The missing one matches nothing and does not reject the others; once created, its vertices are found. Pinned in Task 0 (`aMissingAlternativeRejectsNothingElse`, `anAlternativeCreatedLaterIsFound`).
3. **A Graph Analytical View.** Four places test labels on node or bucket ids and not on a vertex: the hop, the fused chain, the distinct-ends walk and the distinct count. Pinned in Task 1, each against the same query without the view.
4. **A user who may not read one of the alternatives.** Refused or answered exactly as the step-based plan does today when the walk starts from the same node. Pinned in Task 2 (`aDeniedAlternativeIsAnsweredAsBefore`). If the optimizer's start gives another answer, stop and ask: the user decided this for #15730 only.
5. **The same node written twice:** `(a:A)-[:R]->(b:B|C), (b)-[:S]->(d)` keeps the alternatives on `b`; a hop that closes a cycle on a node with alternatives does not lose one. Pinned in Task 0.

---

### Task 0: Row pins and the performance baseline, before any production change

**Files:**
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/CypherReachedLabelAlternativesTest.java`
- Create: `engine/src/test/java/com/arcadedb/query/opencypher/CypherReachedLabelAlternativesBenchmark.java` (`@Tag("benchmark")`)

- [ ] **Step 1: Write the row pins.** Types `A`, `B`, `C`, `D`, `B2 extends B`, `BC extends B, C`; edge types `R`, `S`; one vertex of each type reached by `R` from an `A`, two-hop and cyclic paths over them, a self loop and a pair of parallel edges. One parameterized test asserts literal rows for:
  - `MATCH (a:A)-[:R]->(b:B|C) RETURN b.id`, incoming, undirected, and with `[r:R]` returned;
  - `MATCH (a:A)-[:R]->(b:B|C)-[:R]->(c:C|D) RETURN b.id, c.id`;
  - `MATCH (a:A)-[:R]->(:B|C) RETURN a.id`, `MATCH (a:A)-[:R*1..3]->(b:B|C) RETURN b.id`, `... RETURN DISTINCT b.id`, `... RETURN count(DISTINCT b)`;
  - `MATCH (a:A)-[:R]->(b:B|C)-[:S]->(a) RETURN b.id`, `MATCH (a:A)-[:R]->(b:B|C), (b)-[:S]->(d) RETURN b.id, d.id`;
  - `MATCH (a)-[:R]->(b:B|C) RETURN a.id, b.id`, `MATCH (a:A|D)-[:R]->(b:B|C) RETURN a.id, b.id`;
  - `MATCH (a:A)-[:R]->(b:B|C) WHERE b.id > 1 RETURN b.id`, and the inline map `(b:B|C {id: $id})`.

  Named tests: `aVertexOfTwoAlternativesIsOneRow`, `aMissingAlternativeRejectsNothingElse`, `anAlternativeCreatedLaterIsFound`, and `writesAfterTheHopAreTheSame` for `SET`, `DETACH DELETE b` and `CREATE (b)-[:S]->(:D)` after `MATCH (a:A)-[:R]->(b:B|C)`, asserting counters and resulting counts.
- [ ] **Step 2: Run.** `mvn -o test -pl engine -am -Dtest=CypherReachedLabelAlternativesTest -Dsurefire.failIfNoSpecifiedTests=false`. Expected: PASS on today's code. A failure is a wrong expectation, or an existing bug to file.
- [ ] **Step 3: Write the benchmark**, with the structure of `CypherUnlabelledAnchorBenchmark` (60,000 vertices over `A`, `B`, `C`, 5 edges each, median of 15 runs, no assertion on time):
  - moved: one hop and two hops to `B|C`; `*1..3` from a seek; `count(DISTINCT b)` over `*1..3`;
  - control, single label: one hop and two hops to `B`.
- [ ] **Step 4: Record the baseline twice**, with nothing else running. Keep the outputs in the plan workspace.
- [ ] **Step 5: Commit.** `test(#15731): pin the rows of label alternatives on a reached node`

### Task 1: The expansion operators test alternatives

**Files:**
- Create: `engine/src/main/java/com/arcadedb/query/opencypher/TargetLabels.java`
- Modify: `.../executor/operators/ExpandAll.java`, `GAVExpandAll.java`, `VarLengthExpand.java`, `ExpandToDistinctEnds.java`, `GAVFusedChainOperator.java`; `.../traversal/GAVDistinctEndpointTraverser.java`, `DistinctVertexCounter.java`; `.../executor/steps/ExpandPathStep.java`; `.../optimizer/CypherOptimizer.java` (fused chain and `addTargetLabelFilter`)
- Test: `engine/src/test/java/com/arcadedb/query/opencypher/TargetLabelsTest.java`, `CypherReachedLabelAlternativesTest.java`

**Interfaces:**
- Produces `final class TargetLabels`:
  - `static TargetLabels of(List<String> alternatives)`: null for a null or empty list, the operators' "any vertex".
  - `boolean matches(Vertex vertex)`, `boolean matches(DocumentType type)` (false for a null type), through `Labels.matches(..., true)`.
  - `int[] bucketIds(Schema schema)`: the buckets of every matching vertex type, each once, empty when no type matches.
  - `toString()`: `B|C`, the plan text.
- `setTargetLabel(String)` / `getTargetLabel()` on the three expand operators become `setTargetLabels(TargetLabels)` / `getTargetLabels()`. `reachesAny`, `countInto` and `countThroughView` take a `TargetLabels`.

- [ ] **Step 1: Write the failing tests.** `TargetLabelsTest`: `oneLabelMatchesItsSubtypes`, `anyAlternativeMatches`, `aMissingTypeMatchesNothing`, `aTypeOfTwoAlternativesGivesItsBucketsOnce`, `aVirtualNodeIsTestedOnItsOwnLabels`, `noLabelIsNull`.
- [ ] **Step 2: Run to see them fail**, then write the class and move the operators to it. The optimizer still passes one label, and still declines alternatives. Expected: `TargetLabelsTest` passes, and the whole `com.arcadedb.query.opencypher.**` suite with no test changed except renamed calls.
- [ ] **Step 3: Run the benchmark.** Expected: the two single-label controls stay within the baseline spread. If not, give `TargetLabels` a one-label branch that calls `instanceOf` directly.
- [ ] **Step 4: Commit.** `refactor(#15731): the expansion operators test the labels of a reached node through one class`

### Task 2: Remove the decline

**Files:**
- Modify: `.../optimizer/CypherOptimizer.java`, `OptimizerDecline.java`, `.../optimizer/rules/JoinOrderRule.java`, `.../optimizer/statistics/StatisticsProvider.java`
- Test: `OptimizerDeclineTest`, `CypherPlanningObserverTest`, `CypherMatchPlanningRegressionTest`, `CypherReachedLabelAlternativesTest`, `StatisticsProviderTest`

- [ ] **Step 1: Write the failing tests.**
  - `OptimizerDeclineTest`: `MATCH (a:A)-[:R]->(b:A|B) RETURN b` expects a plan. Add a row for `UNREPRESENTABLE_LABEL_SET`, the one decline left: `MATCH (a:A)-[:R]->(b), (a:B) RETURN b`.
  - `CypherPlanningObserverTest.hearsTheOptimizerDecline` uses that statement.
  - `CypherMatchPlanningRegressionTest`: the old-route test becomes `disjunctionOnTheExpandedNodeRunsOnTheOptimizer`, same rows asserted.
  - `CypherReachedLabelAlternativesTest`: every read-only pin also goes through `BothPaths.assertBothPathsAgree`; `theViewAnswersAsTheRecordsDo` runs the one-hop, two-hop, distinct-ends and distinct-count pins with a Graph Analytical View and asserts from the plan that the view operator ran; `aDeniedAlternativeIsAnsweredAsBefore`.
- [ ] **Step 2: Run to see them fail** on the decline.
- [ ] **Step 3: Implement.** Delete `LABEL_DISJUNCTION_OFF_ANCHOR`, `hasUnanchoredLabelDisjunction` and the comments that explain them. `addTargetLabelFilter` passes `TargetLabels.of(targetNode.getLabels())` in every case. `buildExpansionChain` always runs from the node anchor; the edge seed stays the cheaper of two.
- [ ] **Step 4: Run** the five classes, and `OptimizerDeclineCensusTest` (`-pl census -am`). Expected: PASS.
- [ ] **Step 5: Estimate every alternative, test first.** The average degree reads only the first label of a node (`LogicalNode.getFirstLabel`), so `(b:Small|Huge)` is costed as `Small`, and as `Huge` written the other way round. `StatisticsProviderTest.theDegreeDoesNotDependOnTheOrderOfTheAlternatives` fails first. Then add `getAverageDegree(String relationshipType, List<String> sourceLabels, List<String> targetLabels)`, which counts with `getMatchingVertexCardinality(labels, true)` and caches by the sorted labels; the one-label form delegates to it and keeps its results and cache key. `JoinOrderRule` calls the new form.
- [ ] **Step 6: Run** `com.arcadedb.query.opencypher.**`. Expected: 0 failures.
- [ ] **Step 7: Commit.** `feat(#15731): label alternatives on a reached node run on the optimizer`

### Task 3: Prove it, and measure

- [ ] **Step 1: The suite in shadow mode**, then the TCK suite in shadow mode. Expected: only tests that count reads, calls or allocations fail, and each passes normally; no mismatch beyond #13559, `collect` order and concurrent-writer noise; `LABEL_DISJUNCTION_OFF_ANCHOR` is gone from both censuses.
- [ ] **Step 2: Other users of openCypher.** The `bolt`, `graphql` and `server` tests that run Cypher, with `-am`.
- [ ] **Step 3: Final benchmark**, 4 old and 4 new runs, alternating, alone on the machine. Expected: every shape within the baseline spread, or faster. A slower one is profiled and fixed here; if it cannot be, **stop and ask the user**, with the numbers.
- [ ] **Step 4: Dead code.** Search for what only the moved shape reached, and delete it.
- [ ] **Step 5: Design document.** Mark Tier 1 item 1 complete.
- [ ] **Step 6: Commit**, then the whole-branch review. Its fixes come before one last run of the suite, the census and the benchmark, so that every number in the PR is of the final code. Push and PR only after the user's OK.
