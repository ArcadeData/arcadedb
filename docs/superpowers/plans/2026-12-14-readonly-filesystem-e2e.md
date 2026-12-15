# Read-only Filesystem E2E Tests Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** CI proof that ArcadeDB, embedded and server, opens and queries a database on read-only storage without writing.

**Architecture:** A probe class from the `e2e` test sources runs inside containers of the image under test, against a Docker volume or a loop-mounted disc image. It creates the fixture and later checks it.

**Tech Stack:** JUnit 5, AssertJ, Testcontainers (all already in `e2e/pom.xml`); `xorriso` and `udftools` installed in a derived test image.

**Spec:** `docs/superpowers/specs/2026-12-14-readonly-filesystem-e2e-design.md`

## Global Constraints

- No new Maven dependency.
- Image chosen exactly as `ArcadeContainerTemplate.IMAGE`; embedded and optical tests are skipped when `NATIVE`.
- JSON via `com.arcadedb.serializer.json.JSONObject`; `final` where possible; imports, not fully qualified names.
- A host that cannot loop-mount skips locally and fails when env `CI` is set.
- An engine defect found here gets its own issue and fix, not a change in these PRs.
- No commits: the maintainer commits after review.

Run for every task: `mvn verify -Pintegration -pl e2e -am -DskipTests` once to build, then
`ARCADEDB_DOCKER_IMAGE=<locally built image> mvn verify -Pintegration -pl e2e -Dit.test='ReadOnly*IT'`.

## Review Focus

- Vector index never searched before the database was closed: the first search on read-only storage must answer, not try to persist a graph.
- Two processes reading the same media at once (no `database.lck`): both succeed.
- Container root filesystem read-only too (no writable working directory): queries still succeed, only `/tmp` is writable.
- Database directory is the mount root itself (a VHDX or disc holding one database): it opens.
- A stale `database.lck` on read-only storage: the error names recovery, not a filesystem failure.

---

### Task 1: Probe, fixture and `:ro` volume (embedded)

**Files:**
- Create: `e2e/src/test/java/com/arcadedb/e2e/readonly/ReadOnlyProbe.java`
- Create: `e2e/src/test/java/com/arcadedb/e2e/readonly/ProbeContainers.java`
- Create: `e2e/src/test/java/com/arcadedb/e2e/readonly/ReadOnlyEmbeddedIT.java`

**Interfaces (produces):**
- `ReadOnlyProbe.main(String[] args)`: `args[0]` is `create | check | hash | dirty-check`, `args[1]` the database path. Prints `OK <check>` / `FAIL <check>: <reason>`, exits 1 on any `FAIL`. `hash` prints `<sha256> <relative path>` sorted by path.
- `ProbeContainers.run(String volume, AccessMode mode, String... probeArgs)` returns `Result(long exitCode, String log)`. One-shot container (`OneShotStartupCheckStrategy`), entrypoint `java --add-modules jdk.incubator.vector -cp /probe:/home/arcadedb/lib/*`, user `0`, volume at `/data`, probe classes copied with `MountableFile.forClasspathResource("com/arcadedb/e2e/readonly")`.
- `ProbeContainers.newFixtureVolume()` returns the volume name, created by `create /data/db`. Named Docker volumes, not bind mounts, to avoid host ownership problems.

**Fixture:** `Person` vertices 0..1999 (`id LONG` UNIQUE, `grp INTEGER = id % 10` NOTUNIQUE, `bio STRING` FULL_TEXT containing `alpha` when `id % 100 == 0`, `embedding ARRAY_OF_FLOATS` LSM_VECTOR 4 dims COSINE); `Knows` edges `i -> i+1`; 100 vertices of `EvidenceCommunicationRecordRelationshipAnnotationArchive`; time series `Reading` (`ts`, tag `sensor STRING`, field `value DOUBLE`) with 1000 points. No vector search before close.

**`check` assertions:** `count(*) Person == 2000`; `id = 1234` returns 1; `MATCH (a:Person {id:0})-[:Knows*3]->(b) RETURN b.id` is 3; `shortestPath` 0 to 10 has length 10; `SEARCH_INDEX('Person[bio]','alpha')` counts 20; `vectorNeighbors('Person[embedding]', ..., 5)` returns 5; `count(*) Reading == 1000`; `SELECT FROM Person ORDER BY bio DESC, id` returns 2000; `GROUP BY grp` returns 10. Each of `INSERT`, `UPDATE`, `DELETE`, Cypher `CREATE`, `CREATE VERTEX TYPE` fails with `DatabaseIsReadOnlyException` in the cause chain. Open, close, open again.

- [ ] **Step 1: Write the failing tests** in `ReadOnlyEmbeddedIT`
  - `queriesWorkOnReadOnlyMount`: exit 0, log has no `FAIL`, no `Read-only file system`, no `ReadOnlyFileSystemException`.
  - `nothingIsWrittenOnAWritableMount`: `hash` output equal before and after `check` with `AccessMode.rw`.
  - `uncleanDatabaseIsRefused`: add `database.lck`, run `dirty-check` on `ro`; open throws with message containing `needs recovery`.
  - `twoReadersAtOnce`: two concurrent `check` runs on the same volume both exit 0.
  - `worksWithReadOnlyRootFilesystem`: `withReadonlyRootfs(true)`, tmpfs on `/tmp`, exit 0.
  - `databaseAtMountRoot`: volume whose root is the database directory, exit 0.
- [ ] **Step 2:** Run; expected: compilation failure, `ReadOnlyProbe` missing.
- [ ] **Step 3:** Implement `ReadOnlyProbe` and `ProbeContainers`.
- [ ] **Step 4:** Run; expected: PASS. A failing check that is an engine defect: file an issue, mark that one test `@Disabled("<issue url>")`.
- [ ] **Step 5:** Prove the tests can fail: make `check` open `READ_WRITE`, expect `queriesWorkOnReadOnlyMount` red, revert.

### Task 2: Server on a `:ro` volume

**Files:**
- Create: `e2e/src/test/java/com/arcadedb/e2e/readonly/ReadOnlyServerIT.java`

**Interfaces (consumes):** `ProbeContainers.newFixtureVolume()` (database `db` at the volume root).

- [ ] **Step 1: Write the failing tests.** Server container with the volume `ro` at `/home/arcadedb/databases`, env `arcadedb.server.defaultDatabaseMode=read_only`, `arcadedb.server.rootPassword=playwithdata`, ready on `/api/v1/ready` 204.
  - `queriesWorkOverHttp`: the Task 1 query assertions through `POST /api/v1/query/db`.
  - `writesAreRejectedOverHttp`: each Task 1 write through `POST /api/v1/command/db` answers 4xx or 5xx with `DatabaseIsReadOnlyException` in the body; `count(*) Person` still 2000.
  - `logHasNoFilesystemErrors`: container log has no `Read-only file system` or `ReadOnlyFileSystemException`.
- [ ] **Step 2:** Run; expected: PASS or a real defect (handle as Task 1 step 4).
- [ ] **Step 3:** Prove it can fail: remove the `read_only` env, expect red, revert.

### Task 3: ISO9660 and UDF images

**Files:**
- Create: `e2e/src/test/java/com/arcadedb/e2e/readonly/ReadOnlyOpticalMediaIT.java`
- Create: `e2e/src/test/resources/readonly/disc.sh`
- Modify: `e2e/src/test/java/com/arcadedb/e2e/readonly/ProbeContainers.java`

**Interfaces (produces):** `ProbeContainers.runOnDisc(String volume, String variant)` returns `Result`; `variant` is `rockridge | joliet | udf`. Privileged container built with `ImageFromDockerfile`: `FROM` the image under test, `apk add --no-cache xorriso udftools`. `disc.sh <variant>` builds the image from `/data`, mounts it at `/mnt/disc`, runs `check /mnt/disc/db`; exits 42 when the mount is unsupported.

- `rockridge`: `xorriso -as mkisofs -R -J -joliet-long`, `mount -o loop,ro`
- `joliet`: `xorriso -as mkisofs -J -joliet-long`, `mount -o loop,ro,norock`
- `udf`: `mkudffs`, mount `loop` rw, copy, unmount, mount `loop,ro`

- [ ] **Step 1: Write the failing tests** `rockRidgeDisc` and `udfDisc` (exit 0, no `FAIL`), and `jolietOnlyDisc` (exit 0, or a log line naming the file that could not be opened). Exit 42: `fail` when `CI` is set, else `assumeTrue(false)`.
- [ ] **Step 2:** Run; expected: FAIL, `disc.sh` missing.
- [ ] **Step 3:** Implement. Privileged containers may need `/dev/loopN` nodes created with `mknod`.
- [ ] **Step 4:** Run locally, then confirm in the CI e2e job (`.github/workflows/mvn-test.yml`, `-pl e2e`, no change expected) that nothing was skipped. If the runner lacks `udf`, install `linux-modules-extra-$(uname -r)` in that job.
- [ ] **Step 5:** Record the Joliet outcome on the issue, for the reply to IPED.

---

## Step 2 (tracked, not planned here)

- Read-only SMB share: Samba server container and privileged `cifs` client; needs the `cifs` kernel module.
- Read-only VHDX: separate Windows job using `diskpart` `attach vdisk readonly`.
