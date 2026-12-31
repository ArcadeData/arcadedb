# Crash-atomic DROP TYPE and TRUNCATE TYPE Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a process death during `DROP TYPE` leaves the type whole or gone, and one during `TRUNCATE TYPE` never loses an index definition (issue #14339).

**Architecture:** a drop made in a schema frame unregisters its files at once but deletes them only after `schema.json` without them is on disk; a manifest lets the next open finish the deletion. A truncate stores its index definitions in the schema extension `pendingIndexRebuild`, in the same save that drops the indexes; the open (standalone) or the leader (HA) rebuilds what is still listed there.

**Tech Stack:** Java, JUnit 5, AssertJ, `FailPoints`, `CrashingChildJvm`, Maven. No new dependency.

**Spec:** `docs/superpowers/specs/2026-12-20-crash-atomic-drop-truncate-type-14339-design.md`

Line numbers are those of `main` at 2d5dd456c2. Find the method by name if they moved.

## Global Constraints

- Nothing changes in the replication protocol: no new entry type, section or peer capability.
- A leftover file is deleted at open only when `schema.json` is, byte for byte, one the drop of that file was published with.
- No network, no mocks, no wall-clock assertion, no hand-picked port in a test. Crash images use `FailPoints`.
- `final` on variables and parameters, no braces on one-statement bodies, no fully qualified names, no `System.out`, no em dash, no Claude attribution in source.
- JSON through `com.arcadedb.serializer.json.JSONObject` / `JSONArray` only.
- Lock order stays: database write lock, then the `LocalSchema` monitor, then the `FileManager` monitor. Never save the schema while holding the `FileManager` monitor.
- Do not commit unless the user has approved commits for this work; otherwise leave the changes in the worktree for review. A "checkpoint" below means one or the other.
- One worktree and one PR per phase: `fix/14339-drop-type`, `fix/14339-truncate-type`, `fix/14339-truncate-type-ha`. Phases 2 and 3 ship in the same release.

Run one engine test class with:
`mvn -o -pl engine -am test -Dtest=<Class> -Dsurefire.failIfNoSpecifiedTests=false`

## Review Focus

1. A type dropped while a backup is running: the backup is complete, and the files are gone once it ends (Task 3).
2. A type whose name is not ASCII: its files are named correctly in the manifest and removed at open (Task 4).
3. A drop whose file cannot be deleted, then the same type created again, then a crash: the new type opens on its own files (Task 5).
4. A type renamed or dropped while one of its indexes waits for a rebuild: the definition follows the type, or goes with it (Task 7).
5. A truncate that fails without a crash and is run again: one index per definition, no duplicate and none missing (Task 8).

## Files

| File | Responsibility |
|---|---|
| Create `engine/.../engine/DroppedFilesManifest.java` | Read, write, remove the manifest and decide what a leftover is |
| Create `engine/.../schema/PendingIndexRebuild.java` | One index definition: from a live index, to and from JSON, back to an index |
| Create `engine/.../schema/PendingIndexRebuilds.java` | The set held in the extension: add, remove, rename, mark failed, rebuild |
| Create `ha-raft/.../raft/PendingIndexRebuildRecovery.java` | When a leader rebuilds, and on which thread |
| Modify `engine/.../engine/FileManager.java` | Deferred deletion queue, drop by identity |
| Modify `engine/.../schema/LocalSchema.java` | Frames, save, load, drops: call the units above |
| Modify `engine/.../index/vector/LSMVectorIndex.java`, `engine/.../timeseries/TimeSeriesSealedStore.java` | Side files go through the queue |
| Modify `TruncateTypeStatement`, `TruncateRecordDeleter`, `DropIndexStatement`, `RebuildIndexStatement`, `FetchFromSchemaIndexesStep` | Part 2 in SQL |

---

## Phase 1: DROP TYPE

### Task 1: The deletion queue in FileManager

**Files:**
- Modify: `engine/src/main/java/com/arcadedb/engine/FileManager.java` (`dropFile` 536, `close` 489)
- Test: `engine/src/test/java/com/arcadedb/engine/FileManagerDeferredDropTest.java`

**Interfaces:**
- Produces:
  - `void beginDeferringDrops()` / `void endDeferringDrops()`: for the calling thread only; other threads still delete at once
  - `void deleteSideFile(Path path) throws IOException`: deletes, or queues when the calling thread defers
  - `boolean hasPendingDrops()`, `List<Path> getPendingDrops()`, `Set<Integer> getPendingDropFileIds()`
  - `boolean isPendingDrop(String componentName)`, `boolean isPendingDrop(Path path)`
  - `boolean deletePendingDrops()`: physical deletion; returns true when the queue is empty afterwards

- [ ] **Step 1: Write the failing tests**
  - `aDeferredDropLeavesTheFileOnDiskAndOutOfTheManager`: after `beginDeferringDrops()` and `dropFile(id)`, `existsFile(id)` is false, `getFiles().get(id)` is null, the file exists on disk, `getPendingDropFileIds()` contains `id`, and the recorded changes hold the same DROP entry as today.
  - `deletePendingDropsRemovesTheFiles`: returns true, file gone, queue empty.
  - `aDropOfAnotherThreadIsNotDeferred`: the file is gone when the other thread's `dropFile` returns.
  - `droppingOneOfTwoFilesWithTheSameComponentNameKeepsTheOther`: register `T_0` with ids 3 and 9, drop 3; `getFileByComponentName("T_0").getFileId()` is 9. Then the other way round: drop the one the name map holds, and the survivor takes the name.
  - `aFileThatCannotBeDeletedStaysQueued`: replace the file with a non-empty directory of the same name; returns false, still queued.
  - `closeReleasesQueuedFilesWithoutDeletingThem`.
- [ ] **Step 2: Run them.** Expected: compilation failure, then FAIL.
- [ ] **Step 3: Implement.** In `dropFile`, when the calling thread defers: `syncFile(fileId)` first, then unregister as today and queue the `ComponentFile` instead of calling `deferDrop`/`drop`. `deletePendingDrops` asks `droppedFileHandler.deferDrop(file)` first, as `dropFile` does today; a file taken over by a snapshot window stays queued until it no longer exists on disk. Replace `fileNameMap.remove(name)` with `fileNameMap.remove(name, file)` plus re-registration of a surviving file of that name.
- [ ] **Step 4: Run them.** Expected: PASS. Also run `FileManagerTest*`.
- [ ] **Step 5: Checkpoint.**

### Task 2: The manifest

**Files:**
- Create: `engine/src/main/java/com/arcadedb/engine/DroppedFilesManifest.java`
- Modify: `engine/.../engine/NodeLocalFiles.java` (84), `ha-raft/.../raft/SnapshotManager.java` (353)
- Test: `engine/src/test/java/com/arcadedb/engine/DroppedFilesManifestTest.java`; extend `DatabaseVerifyAndChecksumsTest.NodeLocalFilesChecksum`

**Interfaces:**
- Produces:
  - `static final String FILE_NAME = ".arcadedb-dropped-files.json"`
  - `static void write(Path databasePath, List<Entry> entries) throws IOException`, forced, atomic rename
  - `record Entry(String path, List<String> schemaChecksums)`: path relative to the database directory, or absolute for a file outside it (external buckets)
  - `static String checksumOf(byte[] schemaFile)`: SHA-256, hex
  - `static void recover(DatabaseInternal database, ComponentFile.MODE mode) throws IOException`
  - `static void remove(Path databasePath) throws IOException`

Format: `{"version":1,"files":[{"path":"T_0.3.65536.v1.bucket","schemaChecksums":["..."]}]}`. An entry queued by this save carries the checksum of the new schema. One left over from an earlier save carries that of the schema on disk as well, because its drop is already published there.

- [ ] **Step 1: Write the failing tests**
  - `aMatchingSchemaDeletesTheListedFilesAndTheManifest`
  - `anotherSchemaKeepsTheFilesAndRemovesTheManifest`, with a WARNING that names each file
  - `aLeftoverFromAnEarlierSaveGoesWithEitherChecksum`
  - `aManifestCutShortIsRemovedAndDeletesNothing`: empty, half, and cut inside a multibyte character
  - `anUnknownVersionFailsTheOpen`: the message names the manifest, as the sorted build marker does
  - `readOnlyChangesNothing`
  - `runTwiceIsHarmless`
  - `aPathOutsideTheDatabaseAndItsExternalBucketPathIsRefused`: `../x` is not deleted, WARNING
- [ ] **Step 2: Run them.** Expected: FAIL.
- [ ] **Step 3: Implement.** `recover` drops a listed file that the `FileManager` has registered through `dropFile(id)`, and any other with `Files.deleteIfExists`. It forces the directory after the deletions and before removing the manifest: a manifest lost while a deleted file comes back would leave that file unexplained.
- [ ] **Step 4: Run them.** Expected: PASS.
- [ ] **Step 5: Checkpoint.**

### Task 3: Publish first, delete after

**Files:**
- Modify: `LocalSchema.java` (`recordFileChanges` 7523, `writeSchemaFile` 7316, `executeDroppingFiles` 4344, `load` 724, `createBucket`, the TIMESERIES type creation), `FailPoints.java`, `SortedIndexBuildRecoveryMarker.java` (`create`)
- Create: `engine/src/test/java/com/arcadedb/schema/CrashImages.java`
- Test: `engine/src/test/java/com/arcadedb/schema/DropTypeCrashTest.java`

**Interfaces:**
- Consumes: Tasks 1 and 2.
- Produces:
  - fail points `SCHEMA_BEFORE_DROP_MANIFEST = "schema.beforeDropManifest"`, `SCHEMA_AFTER_DROP_MANIFEST = "schema.afterDropManifest"`, `SCHEMA_AFTER_DROP_PUBLISHED = "schema.afterDropPublished"`, `SCHEMA_AFTER_FILE_DELETED = "schema.afterFileDeleted"`
  - private `LocalSchema.publishPendingDrops()`: saves even with a transaction open or `multipleUpdate` set
  - test helper `CrashImages.take(Database db, Runnable statement, String... points) -> List<Path>`: arms each point with an action that copies the database directory, and returns the images in order
  - test helper `CrashImages.describe(Path image) -> String`: opens the image and lists types, properties, indexes with validity, record counts, and the files on disk

- [ ] **Step 1: Write the failing tests**, in `DropTypeCrashTest`
  - `everyImageOfADropIsTheStateBeforeOrAfter`, parameterized over: document with two buckets and a UNIQUE index; vertex with edges; external property; a type with a super and a sub type. Each image's description equals the one taken before the statement or the one taken after it.
  - `recordsCommittedRightBeforeAnUnpublishedDropAreAllThere`: 10,000 records, drop with no wait, image at `SCHEMA_BEFORE_DROP_MANIFEST`; count is 10,000 and `CHECK DATABASE` reports no error.
  - `aDropInsideATransactionIsPublishedByItsOwnStatement`: right after `DROP TYPE` in an open transaction, `schema.json` does not name the type and its files are gone. The same after a rollback.
  - `aDropWhileASnapshotWindowIsOpen`: the window still reads the file; after it closes, the next save leaves neither file nor manifest.
  - `aFailedSaveKeepsEveryFile`: make `schema.json` unwritable during the save; every file is there, and the next successful save deletes them.
  - `dropBucketDropIndexAndDropMaterializedViewAreTheStateBeforeOrAfter`
- [ ] **Step 2: Run them.** Expected: FAIL; today's images show a type whose buckets are missing.
- [ ] **Step 3: Implement, in this order**
  1. `recordFileChanges`: the outermost frame calls `beginDeferringDrops()` before the callback and `endDeferringDrops()` in its `finally`. With pending drops it saves through `publishPendingDrops()`, also when the callback failed.
  2. `writeSchemaFile(text, version)`: with pending drops, write the manifest with the checksum of `text` in UTF-8, write the schema, `deletePendingDrops()`, force the directory, then remove the manifest if the queue is empty. It sits here, not in `writeNextGeneration`, because `update()` writes the file too.
  3. `executeDroppingFiles`: before taking the indexes out of service, call `PageManager.flushAndSyncWithoutWAL` for each file to probe, 30 s at most in total. If pages are still not on disk, throw `NeedRetryException` ending with "Nothing was changed".
  4. `load`: call `DroppedFilesManifest.recover(database, mode)` before `SortedIndexBuildRecoveryMarker.recoverInterruptedBuilds`.
  5. Before a bucket or a TIMESERIES store is created under a component name or path that `isPendingDrop`, call `publishPendingDrops()`. A type renamed to such a name publishes the drops first too, also inside one `bulkChange` (Ruling O). Nothing else publishes early.
  6. `SortedIndexBuildRecoveryMarker.create`: add `getPendingDropFileIds()` to the baseline.
- [ ] **Step 4: Run them.** Expected: PASS. Then, together: `DropType*Test,SchemaPersistenceTest,SortedIndexBuildRecoveryMarkerTest,SchemaMaintenanceTest,*MaterializedView*Test,*ContinuousAggregate*Test`.
- [ ] **Step 5: Checkpoint.**

### Task 4: Files that bypass FileManager

**Files:**
- Modify: `LSMVectorIndex.java` (`drop`, 12872-12901), `TimeSeriesSealedStore.java` (`deleteFiles` 6418, `drop`), `LocalTimeSeriesType.java` (352)
- Test: `engine/src/test/java/com/arcadedb/schema/DropTypeSideFilesCrashTest.java`

**Interfaces:**
- Consumes: `FileManager.deleteSideFile(Path)`, `CrashImages`.
- Produces: `TimeSeriesSealedStore.deleteFiles(FileManager fileManager, String basePath)`, replacing the one-argument form.

- [ ] **Step 1: Write the failing tests**
  - `everyImageOfADropIsTheStateBeforeOrAfter`, parameterized over: TIMESERIES with sealed and mutable samples; vector index with a built graph, plain and PRODUCT quantized; FULL_TEXT; GEOSPATIAL; HASH; sparse vector; COLUMNAR.
  - `theDatabaseDirectoryHoldsNoFileOfTheDroppedType`, over the same kinds.
  - `aTypeNameThatIsNotAsciiIsCleanedUpAtOpen`: type `Città`, image at `SCHEMA_AFTER_DROP_PUBLISHED`.
- [ ] **Step 2: Run them.** Expected: FAIL for TIMESERIES and vector. COLUMNAR should already pass, since its directories are swept after the save and again at open; if it fails, route its directory through the queue as well.
- [ ] **Step 3: Implement.** In `LSMVectorIndex.drop`, delete the graph's OS file directly only when the file was not dropped through the `FileManager`; send the manifest, ordinal map and PQ file to `deleteSideFile`. Same for the sealed file; its temp files are still deleted at once.
- [ ] **Step 4: Run them**, then `*Vector*Drop*Test,*TimeSeries*Test,*Columnar*Test`. Expected: PASS.
- [ ] **Step 5: Checkpoint.**

### Task 5: Same name again, a real kill, and the cost

**Files:**
- Test: `engine/src/test/java/com/arcadedb/schema/DropAndRecreateTypeCrashTest.java`; extend `ha-raft/.../SchemaSaveOncePerDdlHATest.java`

- [ ] **Step 1: Write the tests**
  - `dropThenCreateTheSameTypeInOneTransaction`, commit and rollback, and `...InBulkChange`, and `...AsTimeSeries`: 100 old records, one new; images at every point. Each opens with the 100 old records, or with the type empty, absent or holding the new record. Never with the old schema over empty files.
  - `aSortedIndexBuildInterruptedAfterADropKeepsTheDroppedFilesUntilPublished`
  - `aLeftoverFileDoesNotShadowTheTypeCreatedAgain`: deletion made to fail, type created again with one record, image; the type holds that record.
  - `aKillDuringDropTypeRecovers` (`@Tag("slow")`): `CrashingChildJvm` with `FailPoints.HALT` at each of the four points.
  - `oneSavePerDropInATransactionAndOneForABulkChange`: count `SCHEMA_AFTER_DROP_PUBLISHED` hits: 3 for three `DROP TYPE` in a transaction, 1 for the same three in `bulkChange`.
  - HA: `aDropReplicatesAndLeavesNoManifestOnAnyNode`, and `aLeaderKilledAfterPublishingADropLocallyIsResynced`.
- [ ] **Step 2: Run them.** Fix in the unit that owns the failure, not in the test.
- [ ] **Step 3: Measure.** Time 100 `DROP TYPE` (one property, one index) before and after, on disk, with nothing else running, and put both numbers in the PR description. More than 60 ms added per drop: stop and report.
- [ ] **Step 4: Full engine unit run and the `ha-raft` schema tests**, `mvn -o -pl engine,ha-raft -am verify -DexcludedGroups=benchmark,vector,slow`, then the `slow` classes above. Expected: no failure that `main` does not have.
- [ ] **Step 5: Checkpoint. Phase 1 PR.**

---

## Phase 2: TRUNCATE TYPE, standalone

### Task 6: The index definition as data

**Files:**
- Create: `engine/src/main/java/com/arcadedb/schema/PendingIndexRebuild.java`
- Modify: `TruncateTypeStatement.java` (remove the inner `IndexDefinition` and `recreateIndex`)
- Test: `engine/src/test/java/com/arcadedb/schema/PendingIndexRebuildTest.java`

**Interfaces:**
- Produces: `PendingIndexRebuild` with
  - `static PendingIndexRebuild of(TypeIndex index)`, `static PendingIndexRebuild fromJSON(String name, JSONObject json)`, `JSONObject toJSON()`
  - `String name()`, `String typeName()`, `List<String> propertyNames()`, `Schema.INDEX_TYPE indexType()`, `String failure()` (null when not failed)
  - `PendingIndexRebuild withTypeName(String)`, `PendingIndexRebuild withFailure(String)`
  - `TypeIndex create(Schema schema)`

- [ ] **Step 1: Write the failing test** `aDefinitionReadBackCreatesTheSameIndex`, parameterized over: LSM_TREE unique and not, each null strategy, COLLATE CI, a manual name, a non-default page size, HASH, FULL_TEXT with per-field analyzers and boosts and BM25 values, GEOSPATIAL with a non-default precision, LSM_VECTOR with every setting of `LSMVectorIndexMetadata` changed, LSM_SPARSE_VECTOR, COLUMNAR with a hierarchy. Assert `index.toJSON()`, `getMetadataForNewFile().getUserSettings()`, name, page size and uniqueness are equal before and after `of -> toJSON -> text -> fromJSON -> drop -> create`.
  Add `everyIndexTypeIsCovered`: the parameter set equals `Schema.INDEX_TYPE.values()` minus any type a truncate cannot hold, each named with its reason.
- [ ] **Step 2: Run it.** Expected: FAIL.
- [ ] **Step 3: Implement.** Persist the index's own `toJSON()` plus `typeName`, `typeIndexName`, `pageSize`, and read it back with the `fromJSON` of the metadata class of that kind. Where a setting does not survive, fix it in that kind's `toJSON`/`fromJSON`. `create` is the body of today's `recreateIndex`, its comments kept.
- [ ] **Step 4: Run it**, with `TruncateTypeIndexTest`. Expected: PASS.
- [ ] **Step 5: Checkpoint.**

### Task 7: The pending set in the schema

**Files:**
- Create: `engine/src/main/java/com/arcadedb/schema/PendingIndexRebuilds.java`
- Modify: `LocalSchema.java` (`setExtension` 2271, `dropIndexes` 2847, `dropTypeInternal` 4123, the type rename), `TypeIndexBuilder.java` (end of the build callback, before its last `return null`)
- Test: `engine/src/test/java/com/arcadedb/schema/PendingIndexRebuildsTest.java`

**Interfaces:**
- Consumes: Task 6.
- Produces, on `LocalSchema`:
  - `static final String PENDING_INDEX_REBUILD = "pendingIndexRebuild"`
  - `void dropIndexesKeepingDefinitions(List<PendingIndexRebuild> definitions)`
  - `List<PendingIndexRebuild> getPendingIndexRebuilds()`, `PendingIndexRebuild getPendingIndexRebuild(String indexName)`
  - `boolean forgetPendingIndexRebuild(String indexName)`
  - `RuntimeException rebuildPendingIndexes(Predicate<PendingIndexRebuild> which)`: the first failure or null; tries every one
  - `AutoCloseable truncateRunning(Collection<String> indexNames)`: while open, `rebuildPendingIndexes` of any other thread skips them

Format: `{"version":1,"indexes":{"<index name>":{...,"failure":"..."}}}`; the extension is absent when empty.

- [ ] **Step 1: Write the failing tests**
  - `theDropAndTheDefinitionsAreOneSave`: one `schema.json` write, holding the definitions and no index.
  - `creatingTheIndexRemovesItsDefinitionInTheSameSave`, also for an index of the same family and properties under another name. An index of another family on the same properties leaves it.
  - `droppingTheTypeRemovesItsDefinitions`, `renamingTheTypeMovesThem` (by alias too).
  - `aFailedRebuildIsMarkedAndNotTriedAgain`: duplicates on a UNIQUE definition; `failure()` holds the cause, it survives a reopen, and the other definitions are rebuilt.
  - `aRetryableFailureIsNotMarked`: a `NeedRetryException` leaves `failure()` null.
  - `theReservedExtensionCannotBeSet`: `setExtension("pendingIndexRebuild", ...)` throws `SchemaException`; `getExtension` still answers a copy.
- [ ] **Step 2: Run them.** Expected: FAIL.
- [ ] **Step 3: Implement.** Not marked as failed: `NeedRetryException` (the leader refusals extend it), `DatabaseIsReadOnlyException`, and any failure once the database is closed. Everything else is marked, with a SEVERE line naming the index, the cause, and the remedies `REBUILD INDEX`, `DROP INDEX` and `CREATE INDEX`. Do not register the set as a `TypeNameDependant`: that would refuse `DROP TYPE`.
- [ ] **Step 4: Run them.** Expected: PASS.
- [ ] **Step 5: Checkpoint.**

### Task 8: The truncate, the open, and SQL

**Files:**
- Modify: `TruncateTypeStatement.java` (`truncateInOwnTransaction`, `rebuildIndexes`), `LocalDatabase.java` (`openInternal`, after `recoverIncrementalMaterializedViewsAfterOpen`), `DropIndexStatement.java`, `RebuildIndexStatement.java`, `FetchFromSchemaIndexesStep.java`, `FailPoints.java`
- Test: `engine/src/test/java/com/arcadedb/query/sql/executor/TruncateTypeCrashTest.java`, `PendingIndexStatementsTest.java` in the same package

**Interfaces:**
- Consumes: Task 7, `CrashImages`.
- Produces: `LocalSchema.rebuildPendingIndexesAfterOpen()`: nothing when READ_ONLY or when `isReplicatedNode()`; never fails the open. Fail points `TRUNCATE_AFTER_BATCH = "truncate.afterBatch"`, `TRUNCATE_AFTER_INDEX = "truncate.afterIndex"`.

- [ ] **Step 1: Write the failing tests**
  - `everyImageOpensWithAllItsIndexes`: 1,000 records, batch size 100, a UNIQUE, a FULL_TEXT and a HASH index; an image after the index drop, after every batch and after every index. In each: the three indexes are valid and defined as before, a lookup by key finds exactly the remaining records, a duplicate is refused, and the extension is absent. The remaining records are not deleted. Also `POLYMORPHIC` with an indexed grandchild.
  - `aTruncateThatFailsAndRunsAgainHasOneIndexPerDefinition`: a listener refuses the 500th delete.
  - `aDefinitionThatCannotBeRebuiltLivesUntilItIsHandled`: duplicates inserted after the drop. The database opens, `SELECT` works by scan, `schema:indexes` lists the name with `valid = false` and the cause in `upgradeWarning`. Then each remedy on its own copy: `REBUILD INDEX` after removing the duplicate, `DROP INDEX`, `CREATE INDEX` on the same properties, `TRUNCATE TYPE` again.
  - `dropIndexStarForgetsThemAll`
  - `aReadOnlyOpenRebuildsNothing`
  - `aKillDuringTruncateRecovers` (`@Tag("slow")`), real kill at both points.
- [ ] **Step 2: Run them.** Expected: FAIL; today the images have no index.
- [ ] **Step 3: Implement.** The definitions of a truncate are those of the live indexes in scope plus the pending ones of the same types, their `failure` cleared. `REBUILD INDEX <name>` and `DROP INDEX <name>` ask `getPendingIndexRebuild(name)` when the schema has no index of that name. `schema:indexes` hides a pending one from a user who cannot read its type, as it does for the others.
- [ ] **Step 4: Run them**, then `Truncate*Test,*IndexStatement*Test,FetchFromSchema*Test,RebuildIndex*Test,DropIndex*Test`, then `mvn -o -pl engine -am verify -DexcludedGroups=benchmark,vector,slow`. Expected: PASS.
- [ ] **Step 5: Checkpoint. Phase 2 PR.**

---

## Phase 3: TRUNCATE TYPE in a cluster

### Task 9: One truncate, one leader

**Files:**
- Modify: `DatabaseInternal.java` (next to `isLeader`, 688), `RaftReplicatedDatabase.java`, `TruncateRecordDeleter.java` (batch commit in `deleteAll`), `TruncateTypeStatement.java`
- Test: `ha-raft/src/test/java/com/arcadedb/server/ha/raft/TruncateTypeLeaderChangeHATest.java`

**Interfaces:**
- Produces: `default long getLeadershipTerm()` on `DatabaseInternal`: 0 when not replicated; in HA the Raft term while this node leads, -1 otherwise or when the term cannot be read.

- [ ] **Step 1: Write the failing tests**, on `BaseRaftHATest` with three nodes
  - `aLeaderThatStepsDownStopsDeleting`: transfer leadership from `TRUNCATE_AFTER_BATCH`. The statement fails with a `NeedRetryException`, and no batch is committed after the transfer is observed.
  - `aLeaderThatLosesAndRegainsLeadershipStopsDeleting`: the node loses leadership and wins it back between the index drop and a batch. The term differs although the node leads again, so the statement fails with a `NeedRetryException` and commits no batch after the loss.
  - `aBatchInFlightMeetsTheSchemaConflict`: hold a batch of the old leader between its preparation and its dispatch while the new leader creates an index on the type. The batch is refused with `ReplicatedSchemaConflictException`, and index and records agree on every node.
- [ ] **Step 2: Run them.** Expected: `aLeaderThatStepsDownStopsDeleting` and `aLeaderThatLosesAndRegainsLeadershipStopsDeleting` FAIL (today the statement deletes through the new leader, and nothing compares the term until Step 3). `aBatchInFlightMeetsTheSchemaConflict` is expected to pass already. **If `aBatchInFlightMeetsTheSchemaConflict` fails, stop and report**: the design relies on that refusal.
- [ ] **Step 3: Implement.** Capture the term BEFORE the indexes are dropped and check, right after the drop, that it is still the current one: the statement is bound to one leadership session, from the drop to the last batch. Before each batch commit, and before the first, compare it with the current one. On a difference or -1, throw a `NeedRetryException` saying that the rest of the records were not deleted and the leader rebuilds the indexes. The statement still tries its own rebuild: on a node elected again it succeeds, elsewhere the refusal is retryable and marks nothing.
- [ ] **Step 4: Run them.** Expected: PASS.
- [ ] **Step 5: Checkpoint.**

### Task 10: The leader rebuilds

**Files:**
- Create: `ha-raft/src/main/java/com/arcadedb/server/ha/raft/PendingIndexRebuildRecovery.java`
- Modify: `ArcadeStateMachine.java` (the leader-change block that submits `recoverMaterializedViewsAsNewLeader`, 2617; shutdown 4987), `RaftHAServer.java` (2790), `RaftHAPlugin.java` (217), `DropDatabaseApplier.java` (99)
- Test: `ha-raft/src/test/java/com/arcadedb/server/ha/raft/TruncateTypeCrashHATest.java`; extend `HaMixedVersionSchemaDeltaIT.java`

**Interfaces:**
- Consumes: `LocalSchema.rebuildPendingIndexes`, `getPendingIndexRebuilds`, `getLeadershipTerm`.
- Produces: `void recoverAsNewLeader(RaftHAServer)`, `void recoverOpenedDatabase(String dbName, DatabaseInternal db)`, `void shutdown()`.

Read the `engine-concurrency` skill first. The wait for leader readiness and the list of open databases follow `MaterializedViewRecovery`; share its readiness wait instead of copying it.

- [ ] **Step 1: Write the failing tests**
  - `aLeaderKilledDuringATruncateLeavesTheIndexesOnEveryNode`: stop the leader at the third batch. On every node, the returning one included: indexes valid, same definition, duplicate refused, extension absent, databases identical.
  - `aWholeClusterRestartedRebuilds`: all nodes stopped during the truncate, with persistent Raft storage.
  - `aDatabaseOpenedAfterTheElectionIsRebuilt`: closed at the election, opened later on the leader.
  - `aRunningTruncateIsLeftAlone`: hold a truncate at a batch and call `recoverAsNewLeader`; no index is created until the truncate ends, and then there is one of each.
  - `aFailedDefinitionIsSeenOnEveryNodeAndNotRetried`: two leadership changes, one build attempt.
  - Mixed versions: a peer running the previous release applies the entry, keeps the extension after a restart, and passes it on when it leads.
- [ ] **Step 2: Run them.** Expected: FAIL, the indexes stay missing.
- [ ] **Step 3: Implement.** One daemon thread of its own, not `lifecycleExecutor`: a long build there would hold up a snapshot download. One run per database at a time. Before each index, check that this node still leads and the database is open and not being replaced. Build through the HA wrapper, so the creation replicates as any other.
- [ ] **Step 4: Run them**, then every `ha-raft` test: `mvn -o -pl ha-raft -am verify -DexcludedGroups=benchmark,vector`. Compare failures with the same run on `main`. Expected: none new.
- [ ] **Step 5: Run the issue's own program** against the three images it describes, and put its output before and after in the PR description.
- [ ] **Step 6: Checkpoint. Phase 3 PR.** Its description closes #14339; those of phases 1 and 2 only refer to it.

## Documentation

After phase 3, in the docs repository: `DROP TYPE` and `TRUNCATE TYPE` say what a crash leaves behind, `TRUNCATE TYPE` says that its indexes are rebuilt at the next open, and `REBUILD INDEX` and `DROP INDEX` say that they accept an index waiting for a rebuild.
