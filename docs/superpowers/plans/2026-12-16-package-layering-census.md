# Package-Layering Census Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fail the build when an engine package gains a new layering violation (#15586).

**Architecture:** One census test in `census` reads the engine module's classes through `CompiledClasses`, collects every
type each class names with ASM's `ClassRemapper` (supertypes, descriptors, generic signatures, annotations, instructions,
method handles), and compares the forbidden edges with a list that can only shrink. Probe classes in the census test
sources, placed in the four real packages, prove the scan sees each shape.

**Tech Stack:** JUnit 5, AssertJ, ASM 9.11.1 (`asm`, `asm-commons`).

**Spec:** `docs/superpowers/specs/2026-12-15-engine-architecture-phases-design.md`, section 0.2

## Global Constraints

- Moves no production code; only `census`, `ATTRIBUTIONS.md` and this plan change.
- Rules, verbatim: `exception` must not depend on any engine package except `database.RID` and `database.Identifiable`;
  `utility` not on `query`, `graph`; `serializer` not on `query`; `engine` not on `query`, `graph`.
- A new dependency fails the test, and so does a listed one that no longer exists.
- The census asserts that the scan still reaches each of the four packages.
- `asm-commons` is test scope, same version as `asm`, BSD 3-Clause, recorded in `ATTRIBUTIONS.md`.
- No commits: the maintainer commits after review (CLAUDE.md).

## Review Focus

- A forbidden type used only in a generic signature (`List<Query>`): flagged.
- A forbidden type used only in an anonymous class or lambda: flagged under the enclosing class.
- A forbidden package renamed or removed: the census fails instead of passing vacuously.
- An inlined `static final` constant from a forbidden package read as an expression leaves a constant-pool class entry: flagged. As a `case` label, annotation value or string concatenation operand it leaves nothing: documented limit.
- A subpackage (`engine.timeseries`, `serializer.json`) is covered by its parent's rule.

---

### Task 1: Census, probes and reviewed list

**Files:**
- Create: `census/src/test/java/com/arcadedb/census/PackageLayeringCensusTest.java`
- Create: `census/src/test/java/com/arcadedb/{exception,utility,serializer,engine}/*LayeringProbe.java`
- Modify: `census/pom.xml` (add `org.ow2.asm:asm-commons:9.11.1`, test scope), `ATTRIBUTIONS.md` (the census asm row)

**Interfaces:**
- Consumes: `CompiledClasses.byModule().get("engine")`, `CompiledClasses.ofTheProbes()`, `CompiledClasses.keyOf(String)`.
- Produces: `static Set<String> violations(Map<String, byte[]> sources, Set<String> engineTypes)` returning
  `"utility/Foo -> query/sql/Bar"` edges, both ends folded by `keyOf`.

- [ ] **Step 1: Write the test and probes, with an empty reviewed set.** Tests:
  - `engineLayersGainNoNewViolation`: `violations - REVIEWED` empty, `REVIEWED - violations` empty.
  - `theScanStillReachesEveryRuledPackage`: each of the four prefixes has at least one engine class; each forbidden
    prefix (`query/`, `graph/`) and allowed type (`database/RID`, `database/Identifiable`) still exists.
  - `theCensusSeesEveryShapeOfADependency`: the probe edges are found exactly (field, signature-only, descriptor,
    cast, class literal, method reference, lambda, anonymous class); `RID`/`Identifiable` from the exception
    probe are not flagged.
- [ ] **Step 2: Run, verify it fails.**
  Run: `mvn -o -q verify -pl census -am -DskipITs -Dtest=PackageLayeringCensusTest -Dsurefire.failIfNoSpecifiedTests=false`
  Expected: `engineLayersGainNoNewViolation` FAILS listing today's violations; the other two pass.
- [ ] **Step 3: Copy the listed edges into `REVIEWED`.** Cross-check a sample against `jdeps -verbose:class engine/target/classes`.
- [ ] **Step 4: Run again.** Expected: 3 tests pass.

### Task 2: Prove the guard on production classes

- [ ] **Step 1:** Add a temporary `engine/src/main/java/com/arcadedb/utility/TmpLayeringProbe.java` with a
  `QueryEngine` field; run the Task 1 command. Expected: FAIL naming `utility/TmpLayeringProbe -> query/QueryEngine`.
- [ ] **Step 2:** Delete the probe, `mvn clean` the engine, run the whole census:
  `mvn -o clean verify -pl census -am -DskipITs -Dtest='com.arcadedb.census.*Test' -Dsurefire.failIfNoSpecifiedTests=false`
  Expected: BUILD SUCCESS, 0 failures.
