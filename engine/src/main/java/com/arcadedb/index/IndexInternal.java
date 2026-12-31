/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.index;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.Component;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.schema.IndexMetadata;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Internal Index interface.
 */
@ExcludeFromJacocoGeneratedReport
public interface IndexInternal extends Index {
  enum INDEX_STATUS {UNAVAILABLE, AVAILABLE, COMPACTION_SCHEDULED, COMPACTION_IN_PROGRESS}

  /**
   * Populates the index by SCANNING the records it covers.
   *
   * @param buildIndexBatchSize    records per chunked commit, for the builds that chunk by record count. Never a
   *                               permission: see {@code sharesCallerTransaction}, which is the one that says whether
   *                               committing is allowed at all
   * @param sharesCallerTransaction whether this build is running INSIDE a transaction somebody else opened, which is
   *                               what lets its scan see records that transaction has written and not committed
   *                               (issue #6324, item 1). A build that shares a transaction may not commit it, and has
   *                               to ask that transaction for its own written copy of each scanned record
   * @param callback               per-record progress callback, or null
   */
  long build(int buildIndexBatchSize, boolean sharesCallerTransaction, BuildIndexCallback callback);

  /**
   * A build that OWNS the transaction it runs in, which is every build reached other than through
   * {@code IndexBuilder#buildCreatedIndex}: it may commit, and there is no caller's uncommitted work for it to see.
   */
  default long build(final int buildIndexBatchSize, final BuildIndexCallback callback) {
    return build(buildIndexBatchSize, false, callback);
  }

  /**
   * The chunked commit every scan-based {@link #build(int, boolean, BuildIndexCallback)} performs: once every
   * {@code buildIndexBatchSize} records the build's transaction is committed and reopened, so indexing a large bucket
   * does not accumulate every entry of it in one transaction.
   * <p>
   * Written once and shared by all four scan-based builds because the condition under which it must NOT run is the
   * subtle half, and four copies of it were four chances to get it wrong. It must not run when the build is sharing a
   * transaction opened by a caller - a {@code CREATE INDEX} inside an open transaction, which is where the records
   * being indexed are the caller's own uncommitted writes (issue #6324, item 1). Committing there would publish
   * whatever else that transaction has done, halfway through a DDL statement the caller has not finished, and would
   * leave the caller holding a transaction object that has already been popped.
   * <p>
   * The permission is a PARAMETER OF ITS OWN and never a value of {@code buildIndexBatchSize}. Spelling it as
   * "batch size 0" would collide with a user-supplied {@code REBUILD INDEX ... WITH batchSize = 0} for any index
   * family that does not chunk by record count - the vector builds chunk by bytes and would read that literal zero as
   * the permission. A non-positive batch size is still treated as "no chunking" rather than as a modulo by zero,
   * which is what the four copies did with it.
   *
   * @param database                the database whose build transaction is being chunked
   * @param processedRecords        how many records the build has indexed so far
   * @param buildIndexBatchSize     records per chunk, fewer when the transaction gets large; non-positive means no chunking
   * @param sharesCallerTransaction when true the build owns nothing and commits nothing
   */
  static void commitBuildBatch(final DatabaseInternal database, final long processedRecords,
      final int buildIndexBatchSize, final boolean sharesCallerTransaction) {
    if (sharesCallerTransaction || buildIndexBatchSize <= 0)
      return;
    // A record can queue thousands of entries (a full-text index), so the chunk also ends on what its transaction holds
    if (processedRecords % buildIndexBatchSize != 0 && !database.getTransaction().isBatchLarge(TransactionContext.LOAD_BUDGET_PARTS))
      return;
    database.getWrappedDatabaseInstance().commit();
    database.getWrappedDatabaseInstance().begin();
  }

  /**
   * The version of {@code scanned} a scan-based build must index: the transaction's own written copy when it has one,
   * the page image the scan handed over otherwise.
   * <p>
   * {@code scanBucket()} answers the written copy itself since issue #16372, which makes this a second guard for a build.
   * Why it matters: a bucket scan reads bytes off pages, and an UPDATE inside a transaction does not touch the page until commit -
   * it is parked as a deferred update and serialized in the first commit phase, precisely so that repeatedly updating
   * the same record does not rewrite the page each time. So a build sharing the caller's transaction (issue #6324,
   * item 1) sees the record's OLD content and would index a key the record no longer has, while the commit-time
   * serialization removes that same key directly on the index and the build's staged entry is replayed on top of it -
   * leaving the stale key behind for good. Asking the transaction closes the gap at the only place the two views can
   * disagree.
   * <p>
   * A build that owns its transaction is answered without asking anything: it is on the per-record hot path of every
   * index build and rebuild in the engine, and there is nothing for a transaction it opened itself to correct.
   *
   * @param database                the database whose transaction may hold a newer copy
   * @param scanned                 the record as the bucket scan produced it
   * @param sharesCallerTransaction whether there is a caller's transaction that could hold a newer copy at all
   */
  static Document buildSourceRecord(final DatabaseInternal database, final Record scanned,
      final boolean sharesCallerTransaction) {
    if (!sharesCallerTransaction)
      return (Document) scanned;

    final TransactionContext tx = database.getTransactionIfExists();
    if (tx != null) {
      final Record written = tx.getWrittenRecord(scanned.getIdentity());
      if (written instanceof Document document)
        return document;
    }
    return (Document) scanned;
  }

  /**
   * The refusal of a build over a record whose indexed value the declared key type cannot read, a STRING 'abc' under an INTEGER
   * property (issue #15035): a refusal over the stored data, answered as the caller's request like the other DDL refusals of that
   * kind (issue #12037), naming the record, not a raw NumberFormatException answered as a server fault.
   * <p>
   * One wording for every path of a build: the record-at-a-time scan of an LSM_TREE and of a HASH index, the sorted and the in-place
   * bulk loader, the shadow file of a HASH rebuild and the records the caller's own transaction wrote. Only a build raises it: an
   * ordinary write, a removal and a lookup keep the conversion they have.
   *
   * @param index the index being built
   * @param rid   the record that holds the value
   * @param e     what the key conversion raised
   */
  static ValidationException unreadableStoredKey(final IndexInternal index, final RID rid, final IllegalArgumentException e) {
    return new ValidationException(ValidationException.Kind.TYPE,
        "Cannot index record " + rid + " in '" + index.getTypeName() + index.getPropertyNames()
            + "': a stored value cannot be read as the declared key type " + Arrays.toString(index.getKeyTypes()) + ", "
            + e.getMessage() + ". Fix or delete the non-conforming records first", e);
  }

  boolean compact() throws IOException, InterruptedException;

  IndexMetadata getMetadata();

  void setMetadata(IndexMetadata metadata);

  void setMetadata(JSONObject indexJSON);

  boolean setStatus(INDEX_STATUS[] expectedStatuses, INDEX_STATUS newStatus);

  default void flush() {
  }

  /**
   * The keys a lookup of {@code keys} reads, in this index's own form: narrowed to the declared key types and folded where
   * the index folds (COLLATE ci), so two values that are one key here come back equal, and every key comes back comparable
   * by this index's comparator. An index that keeps its keys as given returns them unchanged.
   *
   * @throws IllegalArgumentException when a declared key type cannot read a value: such a value is no key of this index
   */
  default Object[] convertLookupKeys(final Object[] keys) {
    return keys;
  }

  /**
   * The keys under which a write of {@code keys}, the indexed values of a record, stores its entry: {@link #convertLookupKeys}, with a
   * value finer than what the key type stores cut to it (issue #16356). A record is compared with the entries of the index through this
   * one: a record the transaction wrote still answers the value as it was given.
   *
   * @throws IllegalArgumentException when a declared key type cannot read a value
   */
  default Object[] convertWrittenKeys(final Object[] keys) {
    return convertLookupKeys(keys);
  }

  /**
   * Recomputes any persisted per-index statistics (e.g. BM25 corpus counters) by rescanning the live data, repairing drift that
   * incremental maintenance cannot reverse (rolled-back transactions, analyzer changes). Most indexes keep no such statistics and
   * this is a no-op. Exposed to SQL via {@code REBUILD INDEX <name> {statsOnly: true}} so operators can repair drift without a
   * full (and far more expensive) index rebuild.
   *
   * @return true if statistics were recomputed (the index keeps such statistics), false otherwise
   */
  default boolean recomputeStatistics() {
    return false;
  }

  /**
   * Performs a lightweight structural/metadata integrity check of the index, independent of record content, and
   * returns a list of human-readable problem descriptions. An empty list means the index metadata is healthy.
   * Used by CHECK DATABASE to surface on-disk corruption (e.g. a damaged hash index metadata page, issue #352)
   * proactively, before it manifests as a cryptic failure during a query.
   */
  default List<String> checkIntegrity() {
    return Collections.emptyList();
  }

  /**
   * Stops everything this index keeps running in the background - timers, thread pools, pooled per-query state -
   * WITHOUT touching its files or its durability state (issue #5418). Most indexes run nothing of the sort and
   * this is a no-op; the LSM vector index is the notable exception, with an inactivity rebuild timer, a graph
   * build pool and a pool of graph searchers.
   * <p>
   * Invoked by {@code LocalDatabase} on close and on drop, right after the index has been flushed. It is
   * deliberately NOT {@link #close()}: that one also closes the index files, which on the database close path
   * must stay open until the pending pages have been flushed and {@code FileManager.close()} closes them.
   */
  default void releaseBackgroundResources() {
  }

  /**
   * Tells an index that a schema reload has published another instance in its place, so nothing reaches this one
   * through the schema any more (issue #8310). Stops the maintenance the index would otherwise start on its own
   * initiative, now and later - which on the retired instance is work done twice, on files the successor owns too -
   * and nothing else: a query that resolved this instance just before the swap may still be running on it, so its
   * files, its state and any work a caller is waiting on are left alone. That is why this is not
   * {@link #releaseBackgroundResources()}, which also cancels a graph build in flight.
   * <p>
   * {@code LocalDatabase} releases only the indexes the schema lists on close and drop, so without this call a
   * retired instance's background work outlives both. Most indexes run nothing of the sort and this is a no-op.
   */
  default void onSuperseded() {
  }

  /**
   * Whether the index can answer what it is for right now. True for every index that is maintained in transaction; a COLUMNAR
   * index answers whether its projection holds a valid state (it can be rebuilding with nothing to serve).
   */
  default boolean isUsable() {
    return true;
  }

  /**
   * Whether this instance holds in-memory state that took work to build and that a freshly built successor would start
   * without (issue #10021): for an LSM vector index, the resident graph. A schema reload replaces every instance, and this is
   * how it tells the ones whose first search is about to become expensive from the ones that were never used. Most indexes
   * hold nothing of the sort and answer {@code false}.
   */
  default boolean isWarm() {
    return false;
  }

  /**
   * Loads now what the first search of this instance would otherwise load on its own thread (issue #10021). Called in the
   * background on the successor of an index that {@link #isWarm()} when a schema reload published it. Safe to call from any
   * thread and concurrently with searches, and a no-op where there is nothing to load.
   */
  default void warmUp() {
    // No-op: an index with nothing resident to load has nothing to warm.
  }

  /**
   * Asks the index to hold off the maintenance it starts on its own initiative, for the duration of a bulk load.
   * <p>
   * "On its own initiative" is the whole distinction: work a read or a write NEEDS is not affected, and neither is
   * anything a caller asked for explicitly. What is suspended is the speculative kind - maintenance an index
   * schedules because it guessed the moment was a good one. During a bulk load that guess is systematically wrong,
   * because the signal it reads (the index going quiet) is produced by the load itself stalling on a compaction, a
   * flush burst or a GC pause, and the maintenance it triggers is then superseded by the rest of the load and has
   * to be done again. On an LSM vector index that mistake costs a full graph rebuild per stall (issue #7357).
   * <p>
   * Reference-counted: every call must be matched by exactly one {@link #resumeBackgroundMaintenance()}, and
   * overlapping suspensions compose rather than cancel each other. Most indexes run no such maintenance and both
   * methods are no-ops for them.
   */
  default void suspendBackgroundMaintenance() {
    // No-op: an index that schedules nothing on its own initiative has nothing to hold off.
  }

  /**
   * Lifts one {@link #suspendBackgroundMaintenance()}. The suspended maintenance resumes once the last one lifts,
   * and an index with work waiting is expected to schedule it then rather than wait for the next mutation.
   * <p>
   * Safe to call without a matching suspension: the count never goes below zero.
   */
  default void resumeBackgroundMaintenance() {
    // No-op, for the same reason suspendBackgroundMaintenance() is one.
  }

  /**
   * Closes the index files. The caller must guarantee that every page committed against this index has already
   * reached disk (e.g. {@code PageManager.INSTANCE.waitAllPagesOfDatabaseAreFlushed(database)}) before calling
   * this: a page still queued for asynchronous flush (the default, see {@code TransactionContext.asyncFlush})
   * finds its file closed underneath it, is left unflushed, and turns the WAL-preserving recovery that follows
   * into a torn page instead of a clean replay (issue #5971). {@code LocalDatabase}'s own close path satisfies
   * this by construction - it never calls this method directly, closing index files only via
   * {@code FileManager.close()} once the database-wide flush has completed.
   */
  void close();

  void drop();

  Map<String, Long> getStats();

  int getFileId();

  Component getComponent();

  Type[] getKeyTypes();

  byte[] getBinaryKeyTypes();

  List<Integer> getFileIds();

  void setTypeIndex(TypeIndex typeIndex);

  TypeIndex getTypeIndex();

  int getPageSize();

  /**
   * Page size to use when this index's configuration is carried over into a NEW index file - a rebuild, or a
   * propagation to a freshly added bucket or sub type. Defaults to the current one, which is what "carry the
   * configuration over" means, but an index whose CURRENT page size is not one it would accept at creation has to
   * answer with a legal one instead (issue #5713).
   * <p>
   * Distinct from {@link #getPageSize()} because the value goes back through the creation path, which validates.
   * A rebuild in particular DROPS the index before recreating it ({@code RebuildIndexStatement.buildIndex}), so
   * handing back a page size creation refuses would delete the index and then fail to build the replacement -
   * turning the documented repair for a damaged index into the thing that loses it.
   */
  default int getPageSizeForNewFile() {
    return getPageSize();
  }

  /**
   * Configuration to replay when this index's definition is carried over into a NEW index file - a rebuild, a truncate,
   * a propagation to a freshly added bucket or sub type, a {@code copyType()}. The companion of
   * {@link #getPageSizeForNewFile()} for everything that is not the page size, and the value to feed
   * {@link IndexMetadata#copy(String, String[], int)} before handing it to a builder.
   * <p>
   * Distinct from {@link #getMetadata()} because that one answers whatever the index stores internally, which for the
   * wrapper index types is the UNDERLYING LSM-Tree's plain {@link IndexMetadata}: a full-text index keeps its analyzers
   * and BM25 configuration in its own {@code FullTextIndexMetadata}, a geospatial one keeps its resolution and layout
   * in its own fields, and neither is reachable through the underlying index. A carry-over site reading
   * {@code getMetadata()} therefore silently recreates the index with the default configuration (issue #5723) - which
   * for a full-text index means a different analyzer and a different ranking.
   */
  default IndexMetadata getMetadataForNewFile() {
    return getMetadata();
  }

  boolean isCompacting();

  /**
   * Whether this bucket index was created by a REBUILD INDEX for a bucket its type index lacked and has not been filled yet. Such a
   * bucket index is not counted by its type index ({@link TypeIndex#isComplete()}), and its schema entry carries the flag, so a stop
   * before the fill reopens without it. Only the kinds the rebuild in place creates bucket indexes for keep it.
   */
  default boolean isAwaitingFill() {
    return false;
  }

  /**
   * Whether the file of this bucket index lost the page that defines it (issue #16249), so it can answer nothing until it is rebuilt.
   * Like one {@link #isAwaitingFill() awaiting its fill}, it does not cover its bucket and queries read the type instead; unlike it,
   * writes are refused, because a unique constraint could not be checked. Only the HASH kind, whose damaged file stays in the schema.
   */
  default boolean isContentMissing() {
    return false;
  }

  /**
   * See {@link #isAwaitingFill()}. A kind that starts or stops keeping the flag must change
   * {@code InPlaceRebuildStrategy.repairsMissingBucketIndexes()} with it (issue #13350).
   */
  default void setAwaitingFill(final boolean awaitingFill) {
    if (awaitingFill)
      throw new UnsupportedOperationException("Index '" + getName() + "' of kind " + getType() + " cannot await a fill");
  }

  boolean isValid();

  boolean scheduleCompaction();

  String getMostRecentFileName();

  /**
   * The definition persisted into {@code schema.json} for this bucket index. It must serialize whatever state the index is
   * in: a schema save serializes every index of every type, so one that throws takes down the save of an unrelated change.
   * The bucket of an orphaned bucket index is resolved through {@link #bucketNameForJSON(Schema, int, String)}.
   */
  JSONObject toJSON();

  /**
   * Best-effort bucket name for the {@code "bucket"} key of a persisted bucket-index definition. A healthy bucket index
   * resolves by its associated bucket id. An orphan whose association was lost ({@code associatedBucketId == -1}: a bucket
   * file deleted before its index, a failed reload, corrupt or imported metadata) is recovered from the
   * {@code <bucketName>_<uniqueId>} naming convention of bucket-index files, so the schema still serializes and the loader
   * can relink it. The empty string when nothing resolves: the loader then treats the entry as an orphan (bucket not found),
   * which is exactly what it is (issues #11569 and earlier for the LSM tree).
   *
   * @param schema    schema of the database the index belongs to
   * @param bucketId  the bucket id the index is associated with, -1 when none
   * @param indexName the index file name, {@code <bucketName>_<uniqueId>} for a bucket index
   */
  static String bucketNameForJSON(final Schema schema, final int bucketId, final String indexName) {
    if (bucketId >= 0) {
      final Bucket bucket = schema.getBucketByIdIfExists(bucketId);
      if (bucket != null)
        return bucket.getName();
    }
    if (indexName != null) {
      final int pos = indexName.lastIndexOf('_');
      if (pos > 0) {
        final String candidate = indexName.substring(0, pos);
        if (schema.existsBucket(candidate))
          return candidate;
      }
    }
    return "";
  }

  IndexInternal getAssociatedIndex();

  void updateTypeName(String newTypeName);

  /**
   * Replay entry point invoked by {@code TransactionIndexContext.applyChanges} at commit time.
   * Default implementation forwards to {@link Index#put(Object[], RID[])}. Wrapper indexes that
   * re-shape keys on the original call (e.g. {@code LSMTreeFullTextIndex} which tokenizes raw
   * text into one posting per analyzed term, or {@code LSMTreeGeoIndex} which tokenizes a WKT
   * shape into GeoHash cells) override this to skip the wrapping logic on replay, since the
   * keys queued onto the transaction are already the storage form (issue #4073).
   */
  default void putReplay(final Object[] keys, final RID[] rids) {
    put(keys, rids);
  }

  /**
   * Replay entry point invoked by {@code TransactionIndexContext.applyChanges} at commit time
   * for REMOVE / REPLACE operations. Default implementation forwards to
   * {@link Index#remove(Object[], Identifiable)}. See {@link #putReplay} for the rationale.
   */
  default void removeReplay(final Object[] keys, final Identifiable rid) {
    remove(keys, rid);
  }

  /**
   * Whether the per-transaction changes of this index must be held in {@code TransactionIndexContext}'s
   * key-ordered map (the default) or can ride an append-only lane replayed in insertion order.
   * <p>
   * The ordered map exists to serve three needs of a classic LSM-Tree index: in-transaction cursor
   * navigation over uncommitted keys, immediate duplicated-key detection on unique indexes, and
   * collapsing repeated operations on the same key so commit replays each key once. Its cost is one
   * {@code O(log n)} comparison chain plus a per-key {@code HashMap} for every queued entry.
   * <p>
   * That trade is wrong for an index whose single record produces many entries. A sparse vector
   * queues one posting per non-zero dimension - hundreds per record on learned-sparse corpora
   * (issue #5411) - none of which is unique, cursor-navigable, or worth deduplicating, since the
   * receiving structure is itself last-write-wins. Returning {@code false} routes those entries to
   * an append-only list that replays in the exact order they were queued, which preserves
   * "the last operation on a posting wins" without any key bookkeeping.
   * <p>
   * An index may only return {@code false} when it is non-unique <b>and</b> exposes no
   * in-transaction read path, since both features read the ordered map back.
   */
  default boolean isTransactionKeyOrderRequired() {
    return true;
  }

  /**
   * Whether the commit replays a transaction's changes of this index in one {@link #replayRemovalsAndBatch} call instead of one
   * {@link #removeReplay} and {@link #putReplay} call per key. For an index that keeps a single live entry per record: the commit
   * keeps only the last write of each RID, so an index holding several keys per record must leave this {@code false}.
   * <p>
   * Concerns the key-ordered lane only, see {@link #isTransactionKeyOrderRequired()}.
   */
  default boolean isReplayedAsBatch() {
    return false;
  }

  /**
   * Commit replay of one transaction's changes of this index, called only when {@link #isReplayedAsBatch()}. The removals go first,
   * and a concurrent reader must see them and the additions as a single step (issue #13229).
   *
   * @param removedRids the RIDs whose entries the transaction retires, possibly repeated
   * @param keysList    the keys to add, at most one per RID
   * @param ridsList    the RIDs to add, parallel to {@code keysList}
   */
  default void replayRemovalsAndBatch(final List<RID> removedRids, final List<Object[]> keysList, final List<RID> ridsList) {
    throw new UnsupportedOperationException("Index '" + getName() + "' does not replay its changes as a batch");
  }

  /**
   * Returns {@code true} when {@link Index#get} answers with a SUPERSET of the matching records that the caller must
   * re-check with the real predicate - a spatial grid approximates a shape with cells, so a cell hit is a candidate,
   * not a match.
   * <p>
   * The consequence is that a row {@code limit} cannot be applied to this index's output: truncating candidates
   * BEFORE the predicate runs drops rows that would have survived it, and does so silently. Both
   * {@link Index#get(Object[], int)} on such an index and {@link TypeIndex#get(Object[], int)} over it therefore
   * ignore a positive limit and return every candidate; the caller applies the limit after filtering
   * ({@code IndexableSQLFunction.shouldExecuteAfterSearch}).
   */
  default boolean isResultApproximate() {
    return false;
  }

  /**
   * Returns a human-readable reason why this index should be rebuilt, or {@code null} when there is none.
   * <p>
   * Two shapes reach this. Most often an index whose on-disk layout predates a change the engine cannot apply in
   * place keeps working with the old layout - correctness first - but does not get whatever the new one buys. The
   * other is an index the current build can no longer read correctly at all, such as one whose physical key order
   * predates the string comparison fix of #5321 and whose lookups therefore return fewer records than a scan
   * (#5802). Either way this is how it says so: the schema load logs it once per database open, and it is exposed as
   * {@code upgradeWarning} on {@code schema:indexes} and {@code schema:index:<name>}, which is what Studio renders.
   * The remedy is always {@code REBUILD INDEX &lt;name&gt;}, so say what is lost and why, not what to type - and,
   * since the two shapes cost the reader very different things, say which one this is.
   * <p>
   * Implementations must keep this cheap and side-effect free: it is called per index on every listing.
   */
  default String getUpgradeWarning() {
    return null;
  }
}
