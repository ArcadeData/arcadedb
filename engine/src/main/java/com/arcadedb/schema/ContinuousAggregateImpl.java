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
package com.arcadedb.schema;

import com.arcadedb.database.Database;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.serializer.json.JSONObject;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class ContinuousAggregateImpl implements ContinuousAggregate, TypeNameDependant, BackingTypeOwner {
  /**
   * The keys of the range the definition of the aggregate in the schema holds for the builds that predate #13049: the range of the
   * deletes, see {@link #getInvalidation}, and the hull of it and of the late appends while one is pending, see {@link #toJSON}.
   */
  public static final String INVALIDATED_FROM_KEY      = "invalidatedFromTs";
  public static final String INVALIDATED_TO_KEY        = "invalidatedToTs";
  /** The keys of the range of the late appends (issue #13049), see {@link #getLateInvalidation}. */
  public static final String LATE_INVALIDATED_FROM_KEY = "lateInvalidatedFromTs";
  public static final String LATE_INVALIDATED_TO_KEY   = "lateInvalidatedToTs";

  private final Database database;
  private final String   name;
  // volatile, not final: a rename of the source type rewrites them in place (#10096), see retargetSourceType()
  private volatile String query;
  private final String   backingTypeName;
  private volatile String sourceTypeName;
  private final long     bucketIntervalMs;
  private final String   bucketColumn;
  private final String   timestampColumn;
  /**
   * The watermark and whether it has ever been set, as ONE value.
   * <p>
   * #8152: 0 used to mean BOTH "the watermark has never been set" and "the watermark is the epoch". A continuous
   * aggregate whose newest bucket legitimately IS the epoch therefore never had its incomplete-bucket rows deleted
   * before being recomputed, so that one bucket accumulated a duplicate on every refresh. The flag separates the two
   * readings; {@link #getWatermarkTs()} keeps answering 0 while unset, which is what the public API always returned.
   * <p>
   * The two are held in one immutable record behind one {@code volatile} rather than as two independent fields, so
   * a reader racing a refresh - {@code SELECT FROM schema:continuousAggregates}, say - cannot observe a new
   * timestamp beside a stale flag. They only mean anything read together (found in review).
   */
  private volatile Watermark              watermark = Watermark.UNSET;
  /**
   * Set while loading a schema written BEFORE #8152 whose watermark is the ambiguous 0 - which, since the defect
   * kept every such watermark at 0, is every aggregate that ever ran on an affected version. Its backing type holds
   * one full copy of the aggregate per refresh that has happened, and simply resuming would add one more before the
   * repaired watermark took hold. The next refresh therefore clears the backing type and rebuilds it once.
   * <p>
   * Not persisted: it exists only between reading such a schema and the first refresh that repairs it, after which
   * the schema is written with the flag this absence stood for.
   */
  private volatile boolean                needsCleanRebuild;
  /**
   * The time range samples of the source type were removed from (issue #10428) since the buckets of the aggregate were last
   * computed, or {@code null} when none were. The refresh only recomputes the bucket open at the watermark and the newer ones, so the
   * buckets behind the watermark keep what they held when they were computed; this is what tells it which of them no longer match the
   * source. One range, the hull of every delete since: recomputing a bucket the delete did not reach gives the rows it already had,
   * so a wider range costs time and never correctness.
   * <p>
   * A delete of the whole type is the whole time range, which starts at the beginning of time: the buckets it reaches are the ones the
   * aggregate holds, since a bucket with no row has nothing to correct. The samples appended behind the watermark are NOT part of
   * this range, they are in {@link #lateInvalidation} (issue #13049): merged into one, a late sample recorded after a delete of the
   * whole type had its range read as "the rows the aggregate holds", and the bucket it belongs to holds none.
   * <p>
   * Part of the definition in the schema, unlike {@link #needsCleanRebuild}: a restart must not forget it, and under HA it has to
   * reach the followers in the replication unit of the delete (a follower promoted to leader would otherwise refresh without it).
   * The refresh that clears the record does not ship the clearing: a follower keeping a cleared record recomputes those buckets once
   * more if promoted, which gives the rows they hold, and every compaction, retention or schema change ships the leader's state.
   */
  private final    AtomicReference<Invalidation> invalidation     = new AtomicReference<>();
  /**
   * The time range samples were appended to behind the watermark (issue #10502) since the buckets of the aggregate were last
   * computed, or {@code null} when none were: the hull of the whole buckets those samples reached, before the watermark. The refresh
   * reads only the samples at or after the watermark, so the samples behind it reach their buckets only through this range, and every
   * bucket of the grid it reaches is recomputed, whether or not the aggregate holds a row for it yet (issue #13049: that is what tells
   * it from {@link #invalidation}).
   * <p>
   * Persisted like {@link #invalidation}, with keys of its own, and also inside the keys of that one as a hull, for a node on a build
   * that predates #13049 (see {@link #toJSON}). The record of a late append is shipped by a schema session of its own, right after
   * the append commits (issue #10634).
   */
  private final    AtomicReference<Invalidation> lateInvalidation = new AtomicReference<>();
  private volatile long                   lastRefreshTime;
  private volatile MaterializedViewStatus status;
  /**
   * The status the schema saves (issue #12252): the last one set with {@link #setStatus}, never the BUILDING of a running refresh
   * ({@link #markRefreshRunning}), so a schema save made while a refresh runs (a late-sample record, another DDL) does not ship
   * BUILDING to the followers, whose load turns it into STALE. The BUILDING set at creation is saved as before.
   */
  private volatile MaterializedViewStatus persistedStatus;
  private final    AtomicBoolean          refreshInProgress = new AtomicBoolean(false);
  private final    AtomicBoolean          refreshRequested  = new AtomicBoolean(false);

  // Runtime metrics (not persisted)
  private final AtomicLong refreshCount          = new AtomicLong(0);
  private final AtomicLong refreshTotalTimeMs    = new AtomicLong(0);
  private final AtomicLong refreshMinTimeMs      = new AtomicLong(Long.MAX_VALUE);
  private final AtomicLong refreshMaxTimeMs      = new AtomicLong(0);
  private final AtomicLong errorCount            = new AtomicLong(0);
  private final AtomicLong lastRefreshDurationMs = new AtomicLong(0);

  // Who created it: its refreshes run with the permissions of this user. Null when no user was bound, or for one stored by a version
  // that did not record it
  private String creator;

  public ContinuousAggregateImpl(final Database database, final String name, final String query,
      final String backingTypeName, final String sourceTypeName,
      final long bucketIntervalMs, final String bucketColumn, final String timestampColumn) {
    this.database = database;
    this.name = name;
    this.query = query;
    this.backingTypeName = backingTypeName;
    this.sourceTypeName = sourceTypeName;
    this.bucketIntervalMs = bucketIntervalMs;
    this.bucketColumn = bucketColumn;
    this.timestampColumn = timestampColumn;
    this.watermark = Watermark.UNSET;
    this.lastRefreshTime = 0;
    this.status = MaterializedViewStatus.VALID;
    this.persistedStatus = MaterializedViewStatus.VALID;
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public String getQuery() {
    return query;
  }

  @Override
  public DocumentType getBackingType() {
    return database.getSchema().getType(backingTypeName);
  }

  public String getBackingTypeName() {
    return backingTypeName;
  }

  /**
   * Why every refresh of this aggregate reads every row it ever wrote, with the statements that stop it, or {@code null} when it does
   * not (issue #10804). The refresh replaces the rows of the buckets at or after the watermark, and the recompute of a range those of
   * the range: an aggregate created before #10804 has no index on its bucket column, so each read of those rows is a scan of the
   * backing type, paid by every append that triggers a refresh. Not built at open: under HA that is a schema change every node would make on
   * its own, so it is named here, for the schema load to report once.
   */
  String getUpgradeWarning() {
    final Schema schema = database.getSchema();
    if (!schema.existsType(backingTypeName))
      return null;
    for (final TypeIndex index : schema.getType(backingTypeName).getAllIndexes(true)) {
      final List<String> properties = index.getPropertyNames();
      if (index.getType() == Schema.INDEX_TYPE.LSM_TREE && !properties.isEmpty() && bucketColumn.equals(properties.getFirst()))
        return null;
    }
    final String type = "`" + backingTypeName + "`";
    final String property = "`" + bucketColumn + "`";
    return "every refresh of continuous aggregate '" + name + "' reads all its rows, its bucket column '" + bucketColumn
        + "' has no index. Run: " + (schema.getType(backingTypeName).existsProperty(bucketColumn) ?
        "" :
        "CREATE PROPERTY " + type + "." + property + " DATETIME; ") + "CREATE INDEX ON " + type + " (" + property + ") NOTUNIQUE";
  }

  @Override
  public String getSourceTypeName() {
    return sourceTypeName;
  }

  /**
   * The source type of this aggregate was renamed (issue #10096): the name that spells it, here and in the defining query,
   * becomes the new one. Done in place because the refresh state (watermark, status, metrics) and the schedulers hold THIS
   * instance. The names are what the schema persists, so the caller saves the schema after. The two writes are not atomic for a
   * refresh racing the rename, which fails once and succeeds on the next one: see {@link MaterializedViewImpl#retargetSourceType}.
   *
   * @param newQuery the defining query naming the type by its new name
   */
  void retargetSourceType(final String newName, final String newQuery) {
    sourceTypeName = newName;
    query = newQuery;
  }

  /** Refuses the drop of its backing type and of its source type (issue #10096). */
  @Override
  public void checkTypeDrop(final LocalSchema schema, final String typeName, final String canonicalTypeName) {
    final String source = sourceTypeName;
    TypeNameDependant.checkNamesResolve(schema, typeName, "continuous aggregate", name, dropStatement(),
        source != null ? List.of(backingTypeName, source) : List.of(backingTypeName));
    if (backingTypeName.equals(canonicalTypeName))
      throw new SchemaException("Cannot drop type '" + typeName + "' because it is the backing type for continuous aggregate '"
          + name + "'. Drop the continuous aggregate first with: " + dropStatement());
    if (source != null && canonicalTypeName.equals(TypeNameDependant.canonicalNameOf(schema, source)))
      throw new SchemaException("Cannot drop type '" + typeName + "' because it is the source type for continuous aggregate '"
          + name + "'. Drop the continuous aggregate first with: " + dropStatement());
  }

  /**
   * Refuses the rename of the backing type, which the aggregate is named after, and of the source type when its query cannot be
   * re-pointed at with certainty (issue #10096).
   */
  @Override
  public void checkTypeRename(final LocalSchema schema, final String oldName, final String newName) {
    if (backingTypeName.equals(oldName))
      throw new SchemaException("Cannot rename type '" + oldName + "' because it is the backing type for continuous aggregate '"
          + name + "': an aggregate is named after its backing type. Drop the continuous aggregate first with: " + dropStatement());
    if (oldName.equals(sourceTypeName) && schema.retargetQuery(query, oldName, newName) == null)
      throw LocalSchema.cannotRepointQuery(oldName, newName, "continuous aggregate", name, dropStatement());
  }

  @Override
  public void carryTypeRename(final LocalSchema schema, final String oldName, final String newName) {
    if (oldName.equals(sourceTypeName))
      retargetSourceType(newName, schema.retargetedQuery("continuous aggregate", name, query, oldName, newName));
  }

  @Override
  public String dropStatement() {
    return "DROP CONTINUOUS AGGREGATE " + name;
  }

  @Override
  public Database getDatabase() {
    return database;
  }

  @Override
  public String kind() {
    return "continuous aggregate";
  }

  @Override
  public String refreshStatement() {
    return "REFRESH CONTINUOUS AGGREGATE " + name;
  }

  @Override
  public String getStatus() {
    return status.name();
  }

  @Override
  public long getWatermarkTs() {
    return watermark.timestamp();
  }

  @Override
  public long getBucketIntervalMs() {
    return bucketIntervalMs;
  }

  @Override
  public String getBucketColumn() {
    return bucketColumn;
  }

  @Override
  public String getTimestampColumn() {
    return timestampColumn;
  }

  @Override
  public long getLastRefreshTime() {
    return lastRefreshTime;
  }

  public void setStatus(final MaterializedViewStatus status) {
    this.status = status;
    this.persistedStatus = status;
  }

  /**
   * Reports BUILDING while a refresh runs, without changing the status the schema saves (issue #12252): the refresh ends by setting
   * the status it settles in.
   */
  void markRefreshRunning() {
    this.status = MaterializedViewStatus.BUILDING;
  }

  public void setWatermarkTs(final long watermarkTs) {
    this.watermark = new Watermark(watermarkTs, true);
  }

  /**
   * {@code true} once a refresh has actually read a bucket out of the defining query - see {@link #watermark}.
   */
  @Override
  public boolean isWatermarkSet() {
    return watermark.set();
  }

  /**
   * Restores the watermark to a previously observed state, flag included. Used to roll back an advance whose
   * persistence failed, which must leave the aggregate exactly as it was rather than pinned at a spurious epoch.
   */
  void restoreWatermark(final long watermarkTs, final boolean watermarkSet) {
    this.watermark = watermarkSet ? new Watermark(watermarkTs, true) : Watermark.UNSET;
  }

  /**
   * {@code true} while this aggregate still carries the duplicate rows of a pre-#8152 database - see
   * {@link #needsCleanRebuild}. Cleared by the refresh that rebuilds it.
   */
  boolean needsCleanRebuild() {
    return needsCleanRebuild;
  }

  void cleanRebuildDone() {
    this.needsCleanRebuild = false;
  }

  /**
   * Both halves of the watermark in ONE read, for a caller that acts on the pair - the refresher decides whether to
   * delete from the flag and what to delete from the timestamp, and two separate getter calls could straddle a
   * concurrent advance.
   */
  Watermark currentWatermark() {
    return watermark;
  }

  /**
   * The bucket boundary the last refresh reached, and whether a refresh has reached one at all. Immutable so that
   * the pair is published - and read - as a unit.
   */
  record Watermark(long timestamp, boolean set) {
    static final Watermark UNSET = new Watermark(0, false);
  }

  /**
   * Samples with a timestamp in {@code [fromTs, toTs]} were removed from the source type (issue #10428), or appended to it behind the
   * watermark (issue #10502): the two are recorded apart, see {@link #getInvalidation} and {@link #getLateInvalidation}. The bounds
   * need not be bucket boundaries: the refresh finds the buckets they reach on the grid the watermark is a start of.
   */
  public record Invalidation(long fromTs, long toTs) {
    Invalidation merge(final Invalidation other) {
      return other == null ? this : new Invalidation(Math.min(fromTs, other.fromTs), Math.max(toTs, other.toTs));
    }
  }

  /**
   * Records that samples in {@code [fromTs, toTs]} of the source type were removed, so the next refresh recomputes the buckets they
   * were in. The caller persists the schema (inside the replication unit of the delete, under HA) when the answer is {@code true}.
   *
   * @return {@code false} when the range was inside the one already recorded, which is then what the schema already holds. It is
   * recorded all the same, as a new instance: a refresh that read the range before this delete must not clear it
   */
  public boolean invalidate(final long fromTs, final long toTs) {
    return record(invalidation, fromTs, toTs);
  }

  /** Merges {@code [fromTs, toTs]} into {@code range}, as a new instance, and tells whether it widened what was there. */
  private static boolean record(final AtomicReference<Invalidation> range, final long fromTs, final long toTs) {
    final Invalidation added = new Invalidation(fromTs, toTs);
    final boolean[] widened = new boolean[1];
    range.updateAndGet(current -> {
      // assigned on every try of the update: the last one is the one that took effect
      widened[0] = current == null || fromTs < current.fromTs() || toTs > current.toTs();
      return added.merge(current);
    });
    return widened[0];
  }

  /**
   * Records the samples an append has just committed with timestamps in {@code [minTs, maxTs]}, when some of them are behind the
   * watermark (issue #10502): the incremental refresh reads only the samples at or after the watermark, so those would never reach
   * their buckets. Called once the append has committed: a refresh that read the source before the commit and cleared the record
   * would lose the samples. Under HA it is also called before the commit, only to ship the record to the followers ahead of the
   * samples (issue #10673); the call after the commit is what the leader relies on. The caller persists the schema when the answer
   * is {@code true}.
   * <p>
   * The range recorded is widened to whole buckets on the grid the watermark is a start of, and clipped to before the watermark (the
   * samples at or after it are read by the refresh anyway). A bucket is recomputed whole whatever part of it the range covers, so
   * the widening costs nothing, and it makes the later samples of a bucket already recorded change nothing the schema holds: a
   * stream of late samples saves the schema once per bucket it reaches, not once per batch.
   * <p>
   * The range is kept apart from the one of the deletes (issue #13049), see {@link #getLateInvalidation}: it is recomputed on the grid,
   * for buckets that hold no row, and the range of a delete of the whole type is not.
   * <p>
   * While a refresh runs, every sample is recorded, whatever the watermark (issue #10633). The refresh may have read the source
   * before this commit, and installs a watermark only when it ends: one past the bucket of a sample it did not read would leave that
   * sample behind it for good. The watermark of before the refresh cannot say which samples those are, so the range is not clipped
   * to it; the refresh that applies the record recomputes only the buckets behind its own watermark. The refresh in progress clears
   * only the record it read (by identity), so the next refresh applies this one. The flag is read BEFORE the watermark: a refresh
   * that is over by then installed its watermark first, and one that begins after it reads the source after this commit.
   * <p>
   * The call made before the commit under HA comes after the append registered itself in flight on its shard (issue #10857): a
   * refresh that this call does not find in progress finds the append, and keeps its watermark at or before the bucket of the oldest
   * sample, so samples that are not late here do not become late by the time they commit. A refresh found in progress clears the
   * record this call made only when it did not find the append, which means it read the record before this call added to it.
   *
   * @return {@code false} when no sample is behind the watermark, or the buckets were already recorded
   */
  public boolean invalidateLateSamples(final long minTs, final long maxTs) {
    if (minTs > maxTs)
      return false;
    final boolean refreshing = refreshInProgress.get();
    final Watermark current = watermark;
    if (refreshing) {
      // no watermark yet (the first refresh is the one running): no grid to widen the range on, the refresh that applies it has one
      if (!current.set() || bucketIntervalMs <= 0)
        return record(lateInvalidation, minTs, maxTs);
      final long anchor = current.timestamp();
      final long lastStart = bucketStart(maxTs, anchor, bucketIntervalMs);
      return record(lateInvalidation, bucketStart(minTs, anchor, bucketIntervalMs),
          lastStart > Long.MAX_VALUE - (bucketIntervalMs - 1) ? Long.MAX_VALUE : lastStart + (bucketIntervalMs - 1));
    }
    // never refreshed: the first refresh reads every sample
    if (!current.set() || minTs >= current.timestamp())
      return false;
    final long watermarkTs = current.timestamp();
    final long lastLate = Math.min(maxTs, watermarkTs - 1);
    if (bucketIntervalMs <= 0)
      return record(lateInvalidation, minTs, lastLate);
    // the start of a bucket of the grid at or before the watermark is at most watermarkTs - bucketIntervalMs, so no overflow
    return record(lateInvalidation, bucketStart(minTs, watermarkTs, bucketIntervalMs),
        Math.min(bucketStart(lastLate, watermarkTs, bucketIntervalMs) + (bucketIntervalMs - 1), watermarkTs - 1));
  }

  /**
   * The start of the bucket {@code ts} is in, on the grid of buckets {@code interval} wide that {@code anchor} (a bucket start, the
   * watermark) is on. {@code ts.timeBucket()} takes fixed units only and refuses a time zone whose offset changes, so every bucket is
   * {@code interval} wide and the grid is known from any one of its starts, whatever origin, offset or zone the query gives it.
   * {@link Long#MIN_VALUE} when the start is before the first representable instant.
   */
  static long bucketStart(final long ts, final long anchor, final long interval) {
    final long offset = Math.floorMod(Math.floorMod(ts, interval) - Math.floorMod(anchor, interval), interval);
    return ts < Long.MIN_VALUE + offset ? Long.MIN_VALUE : ts - offset;
  }

  /**
   * The range of the samples a delete removed, recorded by {@link #invalidate}, or {@code null} when none is pending. The buckets of
   * this range are the ones the aggregate holds: see {@link #lateInvalidation}.
   */
  public Invalidation getInvalidation() {
    return invalidation.get();
  }

  /**
   * The range of the samples an append added behind the watermark, recorded by {@link #invalidateLateSamples}, or {@code null} when
   * none is pending. The buckets of this range are the ones of the grid it reaches, whether or not the aggregate holds a row for them.
   */
  public Invalidation getLateInvalidation() {
    return lateInvalidation.get();
  }

  /** Whether a delete or a late append left buckets that no longer match the source, for the next refresh to recompute. */
  public boolean hasInvalidation() {
    return invalidation.get() != null || lateInvalidation.get() != null;
  }

  /**
   * Forgets {@code recomputed}, the range of deletes a refresh has just recomputed. A no-op when another delete was recorded
   * meanwhile, even one inside the range, which widens nothing: that delete may have landed after the refresh read the source, so the
   * next refresh recomputes it. This rests on the {@link AtomicReference} comparing REFERENCES, and on {@link #invalidate} storing a
   * new instance every time - never an equal record already there - so it is the identity of the record that tells a refresh whether
   * anything was recorded since it read it. The range of the late appends is not touched: it has its own, see
   * {@link #clearLateInvalidation}.
   */
  void clearInvalidation(final Invalidation recomputed) {
    invalidation.compareAndSet(recomputed, null);
  }

  /** {@link #clearInvalidation} for the range of the late appends, which is as exact about what the refresh read. */
  void clearLateInvalidation(final Invalidation recomputed) {
    lateInvalidation.compareAndSet(recomputed, null);
  }

  /** Puts back a range of deletes whose clearing could not be persisted, with whatever was recorded since. */
  void restoreInvalidation(final Invalidation recomputed) {
    invalidation.updateAndGet(current -> recomputed.merge(current));
  }

  /** Puts back a range of late appends whose clearing could not be persisted, with whatever was recorded since. */
  void restoreLateInvalidation(final Invalidation recomputed) {
    lateInvalidation.updateAndGet(current -> recomputed.merge(current));
  }

  /** The width of one bucket, for the refresh to bound the buckets a range reaches. */
  long bucketIntervalMs() {
    return bucketIntervalMs;
  }

  public void setLastRefreshTime(final long lastRefreshTime) {
    this.lastRefreshTime = lastRefreshTime;
  }

  public void updateLastRefreshTime() {
    this.lastRefreshTime = System.currentTimeMillis();
  }

  public boolean tryBeginRefresh() {
    return refreshInProgress.compareAndSet(false, true);
  }

  /** A refresh was asked for and has not begun: see {@link ContinuousAggregateRefresher#incrementalRefresh}. */
  void requestRefresh() {
    refreshRequested.set(true);
  }

  boolean isRefreshRequested() {
    return refreshRequested.get();
  }

  void clearRefreshRequest() {
    refreshRequested.set(false);
  }

  public void endRefresh() {
    refreshInProgress.set(false);
  }

  @Override
  public long getRefreshCount() {
    return refreshCount.get();
  }

  @Override
  public long getRefreshTotalTimeMs() {
    return refreshTotalTimeMs.get();
  }

  @Override
  public long getRefreshMinTimeMs() {
    final long v = refreshMinTimeMs.get();
    return v == Long.MAX_VALUE ? 0 : v;
  }

  @Override
  public long getRefreshMaxTimeMs() {
    return refreshMaxTimeMs.get();
  }

  @Override
  public long getErrorCount() {
    return errorCount.get();
  }

  @Override
  public long getLastRefreshDurationMs() {
    return lastRefreshDurationMs.get();
  }

  public void recordRefreshSuccess(final long durationMs) {
    refreshCount.incrementAndGet();
    refreshTotalTimeMs.addAndGet(durationMs);
    lastRefreshDurationMs.set(durationMs);
    long prev;
    do {
      prev = refreshMinTimeMs.get();
      if (durationMs >= prev)
        break;
    } while (!refreshMinTimeMs.compareAndSet(prev, durationMs));
    do {
      prev = refreshMaxTimeMs.get();
      if (durationMs <= prev)
        break;
    } while (!refreshMaxTimeMs.compareAndSet(prev, durationMs));
  }

  public void recordRefreshError() {
    errorCount.incrementAndGet();
  }

  @Override
  public void refresh() {
    CreatorScope.checkMayAskForRefresh(database, creator, backingTypeName);
    ContinuousAggregateRefresher.incrementalRefresh(database, this);
  }

  @Override
  public void drop() {
    database.getSchema().dropContinuousAggregate(name);
  }

  String getCreator() {
    return creator;
  }

  void setCreator(final String creator) {
    this.creator = creator;
  }

  @Override
  public JSONObject toJSON() {
    final JSONObject json = new JSONObject();
    json.put("name", name);
    json.put("query", query);
    json.put("backingType", backingTypeName);
    json.put("sourceType", sourceTypeName);
    json.put("bucketIntervalMs", bucketIntervalMs);
    json.put("bucketColumn", bucketColumn);
    json.put("timestampColumn", timestampColumn);
    final Watermark currentWatermark = watermark;
    json.put("watermarkTs", currentWatermark.timestamp());
    json.put("watermarkSet", currentWatermark.set());
    final Invalidation pending = invalidation.get();
    final Invalidation pendingLate = lateInvalidation.get();
    // The keys every build reads hold ONE range, as before #13049: the hull of the two while a late append is pending. A follower on a
    // build that predates the late keys (a rolling upgrade) loads them and loses nothing, it recomputes the hull as it always did;
    // the late keys are the exact range of the appends, which this build reads back apart from the range of the deletes
    final Invalidation legacy = pendingLate == null ? pending : pendingLate.merge(pending);
    if (legacy != null) {
      json.put(INVALIDATED_FROM_KEY, legacy.fromTs());
      json.put(INVALIDATED_TO_KEY, legacy.toTs());
    }
    if (pendingLate != null) {
      json.put(LATE_INVALIDATED_FROM_KEY, pendingLate.fromTs());
      json.put(LATE_INVALIDATED_TO_KEY, pendingLate.toTs());
    }
    json.put("lastRefreshTime", lastRefreshTime);
    json.put("status", persistedStatus.name());
    if (creator != null)
      json.put("creator", creator);
    return json;
  }

  public static ContinuousAggregateImpl fromJSON(final Database database, final JSONObject json) {
    final String loadedName = json.getString("name");
    if (loadedName != null && loadedName.contains("`"))
      throw new IllegalArgumentException("Continuous aggregate name loaded from schema contains illegal backtick character: " + loadedName);

    final ContinuousAggregateImpl ca = new ContinuousAggregateImpl(
        database,
        loadedName,
        json.getString("query"),
        json.getString("backingType"),
        json.getString("sourceType"),
        json.getLong("bucketIntervalMs", 0),
        json.getString("bucketColumn"),
        json.getString("timestampColumn"));
    final long loadedWatermarkTs = json.getLong("watermarkTs", 0);
    // A schema written before #8152 carries no flag: fall back to the old reading, where a non-zero watermark is the
    // only one that counts as set. Such an aggregate is healthy - its watermark did advance, so its refreshes did
    // delete before recomputing.
    final boolean legacy = !json.has("watermarkSet");
    ca.watermark = new Watermark(loadedWatermarkTs, json.getBoolean("watermarkSet", loadedWatermarkTs != 0));
    // A LEGACY WATERMARK OF 0 IS THE DEFECT ITSELF (found by CodeRabbit): it cannot be told from "never refreshed",
    // and because the defect pinned every watermark at 0 it also means the backing type already holds one copy of
    // the aggregate per refresh that has run. Resuming normally would add one more, so the next refresh rebuilds
    // from empty instead - which repairs the existing duplication rather than merely declining to add to it.
    ca.needsCleanRebuild = legacy && loadedWatermarkTs == 0;
    // A schema written before #13049 holds ONE range under these keys, the hull of the deletes and of the late appends. It is read as
    // the range of the deletes, which recomputes it exactly as it always did: on the grid when it starts at a timestamp, from the rows
    // of the backing type when it starts at the beginning of time. One written by this build holds the hull of both while a late
    // append is pending (see toJSON): a hull is a range that is wider, never narrower, and recomputing a bucket the delete did not
    // reach gives the rows it already had
    Invalidation deleted = null;
    if (json.has(INVALIDATED_FROM_KEY) && json.has(INVALIDATED_TO_KEY))
      deleted = new Invalidation(json.getLong(INVALIDATED_FROM_KEY), json.getLong(INVALIDATED_TO_KEY));
    Invalidation late = null;
    if (json.has(LATE_INVALIDATED_FROM_KEY) && json.has(LATE_INVALIDATED_TO_KEY))
      late = new Invalidation(json.getLong(LATE_INVALIDATED_FROM_KEY), json.getLong(LATE_INVALIDATED_TO_KEY));
    // the hull of nothing but the late range is the late range: no delete was pending, and the buckets of the range are recomputed
    // once, on the grid, as the range of the late appends
    if (late != null && late.equals(deleted))
      deleted = null;
    ca.invalidation.set(deleted);
    ca.lateInvalidation.set(late);
    ca.lastRefreshTime = json.getLong("lastRefreshTime", 0);
    ca.creator = json.getString("creator", null);
    ca.setStatus(MaterializedViewStatus.valueOf(json.getString("status", "VALID")));
    return ca;
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o)
      return true;
    if (o == null || getClass() != o.getClass())
      return false;
    final ContinuousAggregateImpl that = (ContinuousAggregateImpl) o;
    return Objects.equals(name, that.name);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name);
  }

  @Override
  public String toString() {
    return "ContinuousAggregate{name='" + name + "', status=" + status +
        ", watermarkTs=" + watermark.timestamp() + ", bucketColumn='" + bucketColumn + "'}";
  }
}
