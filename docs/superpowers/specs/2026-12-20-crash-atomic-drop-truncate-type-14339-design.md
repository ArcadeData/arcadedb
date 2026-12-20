# Crash-safe DROP TYPE and TRUNCATE TYPE (#14339)

**Status:** proposed, waiting for approval
**Issue:** https://github.com/ArcadeData/arcadedb/issues/14339 (critical, 27.1.1)
**Code read at:** `main` 2d5dd456c2

## Problem

A process death (kill -9, power loss) in the middle of either statement leaves a database that nothing repairs.

| Statement | What it does today | What a death in the middle leaves |
|---|---|---|
| `DROP TYPE` | Deletes the files one by one, writes `schema.json` once at the end | The type is still in the schema with some files gone: fewer buckets or none, a UNIQUE index that is invalid or gone while the records are there |
| `TRUNCATE TYPE`, outside a transaction | Drops the indexes (saved), deletes the records in committed batches, recreates the indexes from definitions held in memory | The type without its indexes, for good. UNIQUE is no longer enforced and nothing records what the indexes were |

`TRUNCATE TYPE` inside a transaction of the caller is not affected: it keeps the indexes. An HTTP command runs in a transaction
unless the request says `"autoCommit": false`, so the second row is about embedded use and explicit bulk clears.

## Goals

1. After a death at any point of `DROP TYPE`, the next open finds the type complete, or finds it gone. Nothing in between.
2. After a death at any point of `TRUNCATE TYPE`, the type has every index it had, valid, before anyone can write to it
   (standalone), or as soon as a leader is ready (HA).
3. No change to what a statement does when nothing goes wrong, and no new setting.
4. Rolling upgrades keep working in both directions.

## Non-goals

- Making the fast path of `TRUNCATE TYPE` atomic for records. It commits in batches by design (#4817, #6220).
- Enforcing UNIQUE against other sessions while a truncate runs. Today's window stays as it is.
- The TIMESERIES truncate and the lightweight edge delete, which drop no index.
- Other statements made of several schema changes, such as the old paths of `REBUILD INDEX`.

## Approaches

**A. Write the intent in the schema, let the open finish both statements** (option 1 of the issue). One mechanism for both. But
a death early in a `DROP TYPE` then completes a drop that was never acknowledged, the open must run the whole drop again over
missing files, and under HA the intent needs a schema entry of its own before every drop.

**B. Publish first, delete after** (a variant of option 2). The files leave the database in memory, `schema.json` is written
without the type, and only then are the files deleted. A death before the write is the old state, a death after it is the new one
plus leftover files. HA compaction (#11240) and the follower's apply of a schema entry (#12358) already work in this order. It
does not help `TRUNCATE TYPE`, whose window spans many commits.

**C. Replace the buckets of a truncated type with new empty ones.** Fast and atomic, but it skips what deleting a record does:
detaching edges, events and triggers, external values, the indexes of a super type. Not equivalent, so not a fix.

**D. Document it** (option 3). Leaves silent loss of a UNIQUE constraint in a critical issue.

**Recommended: B for `DROP TYPE`, and the intent of A for the indexes of `TRUNCATE TYPE`.** Each statement gets the smaller
mechanism that fits it, and the two parts ship independently.

## Part 1: DROP TYPE publishes first, deletes after

### Normal run

Inside a schema frame (`LocalSchema.recordFileChanges`), `FileManager.dropFile` still unregisters the file and records the change
at once, so the live database and the HA session see what they see today. Only the physical deletion is queued. When the schema is
saved and the queue is not empty:

1. Write a manifest, `.arcadedb-dropped-files.json`, and force it to disk. It lists the queued files and holds a checksum of the
   exact `schema.json` about to be written.
2. Write `schema.json`, as today (forced, atomic rename).
3. Delete the queued files.
4. Delete the manifest. If a file could not be deleted, it stays in the queue and the manifest stays; the next save writes a new
   manifest for what is left. Such a file is listed with the checksum of the schema already on disk as well as the new one, since
   its drop is published in both.

These steps live in `writeSchemaFile`, the one method every write of the file goes through, the close included.

Every drop made in a schema frame gets this: `DROP BUCKET`, `DROP INDEX`, and dropping a materialized view or a continuous
aggregate. Compactions drop files outside a schema frame and already save first, but their swap changes: an LSM or vector
compaction takes the database read lock with an immediate `tryLock` right before the swap and holds it through the swap and the
save that names the new file, so the swap never overlaps a schema change of another thread. When a schema change holds the write
lock, the round gives up as for a busy file, leaves every file as it was, and the index is compacted again once the write lock is
released (or, on an HA leader, once the recording session ends). It never waits for the lock: a schema change can wait for the
compaction (its commit lock, an async worker, the recording session of an HA leader).

### A drop is published by its own statement

Today a schema change inside a transaction is saved at the end of that transaction (#8635). That is the usual case over HTTP. A
drop must not wait that long: `DROP TYPE X; CREATE TYPE X` in one transaction would have both generations of `X` on disk under the
same component names while `schema.json` still describes the old one, and a crash would open the old type on the new, empty files.

So a frame that dropped files saves the schema when it ends, even with a transaction open. This is safe: a schema change is not
transactional and survives a rollback, the postponement exists only to save time, and the commit already saves the schema while its
transaction is open. The cost is one schema save per drop statement inside a transaction.

`bulkChange` keeps its single save. The queue is published early only when a component is about to take the name of a queued file:
a bucket or a TIMESERIES store created under it, or a type renamed to it, in the same statement or in the same `bulkChange`. A
rename onto a queued dropped name publishes the drops first, like a creation, or the old schema would open the renamed files as the
dropped type's after a crash. A sorted index build counts the queued files in its baseline, so its recovery does not delete them.

### At open

With a manifest present, in READ_WRITE mode, at the start of the schema load and before any component is created or any other
recovery runs:

| `schema.json` on disk | Meaning | Action |
|---|---|---|
| Checksum differs from the manifest's | The drop was not published, or another version has saved the schema since | Keep every file, remove the manifest |
| Checksum matches | The drop was published, and nothing has changed since | Delete the listed files, remove the manifest |

- Files are deleted only when the schema is, byte for byte, the one published with the drop. No list of owners is needed, and a
  downgrade cannot lead to the deletion of a file that came back into use. The worst case is an unused file left on disk, which is
  logged by name.
- A manifest that cannot be parsed was cut short before step 2, so nothing was published: log and remove it.
- A READ_ONLY open changes nothing and leaves the manifest for the next writer.
- `FileManager.dropFile` must unregister by identity. Two files can carry one component name at open, and removing the old one by
  name would take the live one out of the set that is synced to disk.

### Traps

1. **Pages not yet on disk.** Dropping a component discards its pages from the flush queue. Today that is harmless, since the file
   is going. Now the file must be complete if the drop is not published. So its pending pages are flushed and the file is forced
   before the first change. If that takes more than 30 seconds, the statement is refused as retryable and nothing is changed.
2. **Files deleted outside `FileManager`.** All of these must go through the queue:
   - the sealed files of a TIMESERIES type (`TimeSeriesSealedStore`);
   - the graph manifest and PQ files of a vector index, and the direct delete of its graph file that runs when the file still exists
     after `dropFile`, which would now always be true;

   The COLUMNAR projection directories are the exception: they are deleted during the statement, before the save. A projection is
   derived from the records, so a crash there loses nothing: the next open rebuilds it. A test covers them.
3. **Files held by a backup.** A snapshot window can take over a deletion (#6075). Such files stay in the manifest until they are
   gone.

### Failures without a crash

- The checks made before the first change (files deletable, indexes not compacting, no dependants) stay.
- If the save fails, the files are kept and the queue waits for the next save, as the schema stays dirty.
- If a deletion fails after publication, the statement has succeeded: log a warning and retry at the next save or open.
- Disk space is released at the end of the statement instead of file by file.

### HA

Nothing on the wire changes. The manifest is a local file and is not part of a snapshot or a backup. A leader that dies before its
entry is published is still quarantined by `SchemaSessionMarker` and resynced. A follower already writes the schema first and drops
the files after, and replays the entry if it dies in between.

A follower cannot refuse a committed entry the way a statement is refused, so before a replicated rename or a sealed install puts
a file at a path its own manifest still lists (a deletion or a manifest rewrite that failed while it led), the path leaves
`publishedDrops` and the manifest first. If the manifest cannot be written again it is removed (a leaked file rather than a lost
one); if that fails too, the apply fails as on any I/O error. A rename deletes the leftover at that path whatever the state of its
drop, because the committed schema has no type there; an install replaces it. A schema load keeps a file whose drop is only
queued: it is the live file of the type the cluster still has.

## Part 2: TRUNCATE TYPE never loses an index definition

### Normal run

1. In **one** schema frame: store the index definitions under a reserved schema extension, `pendingIndexRebuild`, and drop the
   indexes. One save, one HA entry. No state exists in which the indexes are gone and the definitions are not recorded.
2. Delete the records in batches, as today.
3. Recreate each index. The frame that creates an index also removes its definition from the pending entry.

If a rebuild fails without a crash, for example on duplicates, its definition now stays recorded instead of being lost. See
"A definition that cannot be rebuilt".

A definition holds the index name, type, properties, kind, uniqueness, null strategy, page size and the kind-specific metadata:
what `IndexDefinition` carries in memory today. Every index kind needs a save-and-read-back test, because a setting lost here is
an index that comes back different (#4359, #5742).

### After a crash: restore the indexes, do not resume the deletion

The indexes are rebuilt over the records that are still there. The remaining records are **not** deleted.

- It is what the statement does today when it fails without a crash, so there is one behaviour to explain.
- The truncate was never acknowledged. Deleting user data at startup, on the strength of a statement whose caller got an error,
  is the worse surprise. It would also run triggers and listeners during the open.
- Running the statement again finishes the job.

This differs from option 1 of the issue, which finishes the deletion, and from its expectation that every crash image is the state
before or after. For records, a truncate outside a transaction has never offered that.

### Who rebuilds

| | When | How |
|---|---|---|
| Standalone | During the open, after the WAL replay | Before the open returns, so no write can slip in without the UNIQUE check. The time depends on the records left, and it is paid only after such a crash |
| HA | When a leader becomes ready, and when a database opens on a leader that already is | In the background, on the leader only, through the normal replicated index creation. Not on the Raft threads |

- **One truncate, one leader.** A leader tracks its running truncates in memory, so it does not take its own for a dead one. A
  leader that steps down while alive is the harder case: it can still commit deletes through the new leader, which would delete
  records under the indexes being rebuilt, the hazard of #4352. So the truncate checks before each batch that this node still leads
  in the term it started in, and fails with a retryable error when it does not. A batch already in flight meets the existing refusal
  of transactions prepared before a schema change (`ReplicatedSchemaConflictException`). That must be proved by a test.
- `DROP TYPE` removes the definitions of the type, and a rename updates them.

### A definition that cannot be rebuilt

The usual cause is duplicates written while the truncate ran. Retrying at every open would repeat a long build that fails every time.

- The first failed attempt marks the definition as failed, with its cause. Later opens and leaders log it and do not retry.
- The database opens and serves the type without that index, with a SEVERE line that names the index, the cause and the remedies.
- `REBUILD INDEX <name>` tries again. `DROP INDEX <name>` discards the definition. Creating an index of the same family on the same
  properties replaces it. Running the truncate again rebuilds it with the others.
- A failed definition is listed in `schema:indexes` as not valid, so it can be found without reading the log.

### Compatibility

- `extensions` is an existing, generic section of the schema document. Older versions keep entries they do not know and send them
  on. So the replication protocol does not change and no peer capability is needed.
- An older leader ignores the entry, and the first upgraded leader rebuilds. That is no worse than today.
- The entry is internal: exports and imports leave it out, and `setExtension` refuses the reserved name.

## Testing

Crash images make this deterministic without killing a process: copy the database directory at each step, open each copy, and
describe it. The program in the issue is the starting point.

1. **`DROP TYPE`**: an image before the manifest, after it, after the schema save, and before each file deletion. Each is the
   state before or the state after, with no leftover file once opened. Over document, vertex with edges, TIMESERIES, external
   property and sub-typed types, and every index kind.
2. **Dropped and created again** under the same name: in one transaction (commit and rollback), in `bulkChange`, and as TIMESERIES.
   An image at every step, plus a sorted index build on another type interrupted right after the drop.
3. **Other drops**: one image test each for `DROP BUCKET`, `DROP INDEX` and a materialized view.
4. **Pages and manifest**: records committed just before an unpublished drop are all there. A manifest cut short, one left by a
   downgrade with a file back in use, a READ_ONLY open, a recovery interrupted and run again, a deletion that fails.
5. **`TRUNCATE TYPE`**: an image at every batch and at every index rebuild. After the open every index is there, valid and equal in
   definition, and a duplicate is refused. Also `POLYMORPHIC`, and the whole life of a definition that fails on duplicates.
6. **HA**: the leader is stopped in the middle of a truncate, and the new leader restores the indexes on every node. A leader
   that steps down while alive stops deleting. A truncate that is still running is left alone.
7. **Mixed versions**: a peer that does not know the pending entry applies it, keeps it and passes it on.
8. **One real kill** per statement, with the existing `CrashingChildJvm` harness.

## Delivery

| Step | Content | Depends on |
|---|---|---|
| 1 | Part 1, with tests 1 to 4 | - |
| 2 | Part 2 for a standalone database, with test 5 | - |
| 3 | Part 2 for HA, with tests 6 and 7 | Step 2 |

Steps 2 and 3 should ship in the same release: with step 2 alone, an HA cluster records the definitions but does not act on them.

## Risks

- **Part 1 touches every file drop made by a schema change.** A mistake leaves files behind or deletes one in use. The second is
  the dangerous one, hence the exact match at open.
- **Drops inside a transaction cost one more schema save each.** Dropping many types belongs in `bulkChange`.
- **A slow open** after a crash during the truncate of a very large type. The log says which index is being rebuilt, and why.

## Decisions for the maintainer

1. After a crashed truncate, restore the indexes and keep the remaining records (proposed), or finish the deletion?
2. Standalone, wait for the rebuild during the open (proposed), or open at once and rebuild in the background, with UNIQUE not
   enforced meanwhile?
3. Part 1 covers every drop made in a schema frame (proposed), or `DROP TYPE` alone?
