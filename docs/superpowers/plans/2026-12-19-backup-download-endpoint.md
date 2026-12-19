# Backup Download Endpoint Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A root client can download, verify and remove a backup archive over HTTP from the node that holds it (#15629, step 1).

**Architecture:** Every backup writes a SHA-256 file beside its archive before the archive gets its final name. One new handler serves `GET` and `DELETE` on `/api/v1/server/backups/{database}/{archive}` for the node that is asked, resolving names through `ServerControlPlane`. `trigger backup` also names the writing node.

**Tech Stack:** Java, Undertow, JUnit 5, AssertJ.

**Spec:** issue #15629 (step 1) and Part 1 of `docs/superpowers/specs/2026-12-19-backup-restore-design.md` in ArcadeData/arcadedb-operator.

## Global Constraints

- Root only (`checkRootUser`): any other user gets 403.
- The endpoint is never forwarded to the leader.
- Unknown archive, or a name with `/`, `\`, `..` or not ending in `.zip`: 404, nothing read outside the database's backup directory.
- Nothing proportional to the archive size is held in heap.
- Additive only: no existing response field, replicated entry or command changes meaning.
- The log has one line per download and per delete: user, database, archive, remote address.
- No new dependency. `final` where possible, no fully qualified names, no `System.out`. Test ports come from the fixtures.

## Review Focus

- An archive written by an older server has no digest file: it must download, without `ETag`, not fail.
- `Range` that starts at or past the end: 416 with `Content-Range: bytes */<size>`, not an empty 206.
- The archive is deleted (by retention) while it is downloaded: the client must see a broken transfer, never a short 200 that looks complete.
- The client stops reading: the worker thread must be released (`WriteBoundedOutputStream`).
- A database name with a space or a percent-encoded character resolves once, and an encoded `%2e%2e%2f` is refused.

---

### Task 1: Every backup archive has a SHA-256 file

**Files:**
- Modify: `integration/src/main/java/com/arcadedb/integration/backup/format/FullBackupFormat.java`
- Modify: `server/src/main/java/com/arcadedb/server/ServerControlPlane.java` (`listBackups`, `deleteBackup`)
- Modify: `server/src/main/java/com/arcadedb/server/backup/BackupRetentionManager.java`
- Test: `integration/src/test/java/com/arcadedb/integration/backup/BackupDigestTest.java`, `server/src/test/java/com/arcadedb/server/backup/BackupDigestLifecycleIT.java`

**Interfaces:**
- Produces: file `<archive>.sha256` holding 64 lowercase hex characters; `FullBackupFormat.DIGEST_SUFFIX = ".sha256"`; `static String ServerControlPlane.readBackupDigest(Path archive)`, null when the file is absent or is not 64 hex characters; `list backups` entries gain `sha256`, omitted when null.

- [ ] **Step 1: Write the failing tests**

```java
// BackupDigestTest
void digestFileMatchesTheArchive()          // content equals SHA-256 of the .zip bytes
void failedBackupLeavesNoDigestFile()
void overwriteReplacesTheDigest()           // -o: digest is the new archive's
// BackupDigestLifecycleIT extends BaseGraphServerTest
void listBackupsReportsTheDigest()
void listBackupsOmitsTheDigestOfAnOlderArchive()   // delete the .sha256 first: entry present, has("sha256") false
void deleteBackupRemovesTheDigestFile()
void retentionRemovesTheDigestFile()
void digestFilesAreNotListedAsBackups()
```

- [ ] **Step 2: Run them, expect FAIL** (`mvn -o -pl integration -am test -Dtest=BackupDigestTest -Dsurefire.failIfNoSpecifiedTests=false`; ITs with `verify -Dit.test=BackupDigestLifecycleIT -Dfailsafe.failIfNoSpecifiedTests=false` on `-pl server -am`)
- [ ] **Step 3: Implement.** After `writeBackup`, hash the partial file by streaming it, and write the digest file before `publishBackupFile`, so a published archive always has one. With `-o`, remove the old digest before publishing, so a crash leaves no digest rather than a wrong one. The failure path removes the new digest file. Delete and retention remove it with `Files.deleteIfExists`, after the archive; failing to remove it is logged, not an error.
- [ ] **Step 4: Run the tests and the classes matching `*Backup*` in `integration` and `server`, expect PASS**
- [ ] **Step 5: Commit** `feat(#15629): every backup archive has a SHA-256 file beside it`

### Task 2: `trigger backup` says what it wrote and where

**Files:**
- Modify: `server/src/main/java/com/arcadedb/server/ServerControlPlane.java` (`executeImmediateBackup`)
- Test: `server/src/test/java/com/arcadedb/server/backup/BackupApiCommandsIT.java`, `ha-raft/src/test/java/com/arcadedb/server/ha/raft/BackupDownloadIT.java`

**Interfaces:**
- Consumes: `readBackupDigest`.
- Produces: the answer gains `server` (`server.getServerName()` of the writing node), `fileName` (no directory), `size` (long) and `sha256`. `result` and `backupFile` are unchanged.

- [ ] **Step 1: Write the failing tests**

```java
// BackupApiCommandsIT
void triggerBackupNamesTheArchiveItsSizeDigestAndServer()
// BackupDownloadIT extends BaseRaftHATest, 2 servers, one backup directory per server as in Issue12417BackupCommandsOnFollowerIT
void aBackupTriggeredThroughAFollowerNamesTheLeader()   // server equals the leader's getServerName()
```

- [ ] **Step 2: Run, expect FAIL. Step 3: Implement. Step 4: Run, expect PASS**
- [ ] **Step 5: Commit** `feat(#15629): trigger backup names the node that wrote the archive`

### Task 3: Download and delete an archive on the node that holds it

**Files:**
- Create: `server/src/main/java/com/arcadedb/server/http/handler/BackupArchiveHandler.java`
- Modify: `server/src/main/java/com/arcadedb/server/http/HttpServer.java` (both routes on `/server/backups/{database}/{archive}`)
- Test: `server/src/test/java/com/arcadedb/server/backup/BackupDownloadIT.java`, the `ha-raft` `BackupDownloadIT`

**Interfaces:**
- Consumes: `ServerControlPlane.resolveBackupFile`, `deleteBackup`, `readBackupDigest`.
- Produces: `GET` 200 or 206 with `Content-Type: application/zip`, `Content-Length`, `Accept-Ranges: bytes`, `Content-Disposition: attachment; filename="<archive>"` and, when known, `ETag: "<sha256>"`; `DELETE` 200 `{"result":"ok"}`.

- [ ] **Step 1: Write the failing tests**

```java
// server BackupDownloadIT extends BaseGraphServerTest
void downloadReturnsTheExactBytes()               // SHA-256 of the body == ETag == trigger's sha256
void downloadedArchiveRestoresIntoANewDatabase()
void anArchiveWithoutDigestDownloadsWithoutETag()
void aRangeResumesAPartialDownload()              // 206, Content-Range, the two halves equal the archive
void aRangePastTheEndIs416()
void aStaleIfRangeGetsTheWholeArchive()           // If-Range with another ETag: 200
void invalidNamesAre404()                         // %2e%2e%2fx.zip, ..%5cx.zip, notes.txt, x.zip.partial, x.zip.sha256, unknown.zip
void anUnknownDatabaseIs404()
void aNonRootUserIs403()                          // GET and DELETE; the archive is still there
void aDatabaseNameWithASpaceIsServed()
void aLargeArchiveIsStreamed()                    // 256 MB sparse .zip; count the handler's reads: none above 64 KB
void deleteRemovesTheArchiveAndItsDigest()        // second DELETE: 404
// ha-raft BackupDownloadIT
void aFollowerServesAndDeletesItsOwnArchive()     // archive placed only in the follower's directory: 200 there, 404 on the leader
void theArchiveNamedByTriggerIsOnTheNamedServer()
```

- [ ] **Step 2: Run, expect FAIL (404 for every request)**
- [ ] **Step 3: Implement.** Extend `AbstractServerHttpHandler`, on a worker thread, writing through `WriteBoundedOutputStream` with one 64 KB buffer, and return null once the response has started. Open the file before sending headers and take the length from the open channel. If the file ends early, close the connection instead of ending the response normally. Support one range; several ranges are answered 200 with the whole archive. Map `BackupRefusedException` from name resolution to 404.
- [ ] **Step 4: Run, expect PASS, then the existing `*Backup*` and `*Restore*` classes of both modules**
- [ ] **Step 5: Commit** `feat(#15629): download and delete a backup archive on the node that holds it`

### Task 4: Contract

**Files:**
- Modify: `server/src/main/java/com/arcadedb/server/http/handler/openapi/CoreApiSpec.java`
- Modify: `studio/src/main/resources/static/js/studio-api.js` (both endpoints in the API list)
- Test: the existing OpenAPI tests (`OpenApiSpecGeneratorTest`, `OpenApiSchemaSweepTest`) and Studio `npm test`

**Interfaces:**
- Produces: both operations with the parameters, the `Range` and `If-Range` headers, 200 / 206 / 401 / 403 / 404 / 416, a binary response body, and the new optional fields of `trigger backup` and `list backups` wherever those answers are described.

- [ ] **Step 1: Write the failing test** `backupArchivePathIsDeclared()` in `OpenApiSpecGeneratorTest`: path present with `get` and `delete`; the 200 body of `get` is `application/zip`, `string` / `binary`
- [ ] **Step 2: Run, expect FAIL. Step 3: Implement. Step 4: Run, expect PASS**
- [ ] **Step 5: Commit** `feat(#15629): declare the backup archive endpoint in the OpenAPI contract`

## After the last task

- `mvn -o -pl server,ha-raft,integration -am verify -Dit.test='*Backup*,*Restore*' -Dtest='*Backup*,*Restore*,OpenApi*,PluginApiSpecTest' -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false`: BUILD SUCCESS.
- Documentation for arcadedb-docs goes through the post-merge step: the endpoint, the `.sha256` file, and that a backup does not contain users, groups or tokens (#15716).
- Not in this plan: a gRPC equivalent, upload to object storage (step 2 of the issue).
