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
package com.arcadedb.function.sql.vector;

import com.arcadedb.database.BaseRecord;
import com.arcadedb.database.BasicDatabase;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.RecordEventsRegistry;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.vector.GroupAdmissionState;
import com.arcadedb.index.vector.GroupedTopUpPlanner;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.index.vector.VectorQuantizationType;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.MultiTypeIndexes;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.utility.IntHashSet;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.RidHashSet;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Returns the K neighbors from a vertex. This function requires a vector index has been created beforehand.
 * <p>
 * The {@code rerank} option (issue #10514) is the number of candidates per requested neighbour that a PRODUCT index walks on
 * its PQ codes and then scores again on the stored vectors; {@code 0} returns the PQ scores. A BINARY index takes it too, for
 * the candidates it walks on its one-bit codes (issue #10968), and reranks at least one per neighbour. It is ignored for
 * {@code groupBy} searches and for the other quantizations.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLFunctionVectorNeighbors extends SQLFunctionVectorAbstract {
  public static final  String NAME     = "vector.neighbors";
  private static final String DISTANCE = "distance";

  private static final Set<String> OPTIONS = Set.of("efSearch", "filter", "where", "groupBy", "groupSize", "maxDistance",
      "rerank");

  // Hard cap on the candidate pool the index is asked to materialize when grouping is enabled.
  // Prevents memory exhaustion on pathological combinations of `k` and `groupSize` (e.g. k=1000,
  // groupSize=1000 would otherwise request 5,000,000 candidates). Shared with the stale top-up of every k-NN entry point.
  private static final int MAX_FETCH_CANDIDATES = VectorUtils.MAX_FETCH_CANDIDATES;

  public SQLFunctionVectorNeighbors() {
    super(NAME);
  }

  @Override
  public int getMinArgs() {
    return 3;
  }

  @Override
  public int getMaxArgs() {
    return 4;
  }

  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {
    checkArity(params);

    if (params[0] == null)
      throw new CommandSQLParsingException("index name is null");

    final String indexSpec = params[0].toString();

    Object key = params[1];
    if (key == null)
      throw new CommandSQLParsingException("key is null");

    if (key instanceof List<?> list)
      key = list.toArray();

    final int limit = parseNeighborCount(params[2]);

    // Optional 4th parameter. Either:
    //   - a number: efSearch (backward-compatible positional form)
    //   - a map: options {efSearch, filter, where, groupBy, groupSize, maxDistance, rerank}
    // The scalar options are read and checked before the k = 0 answer, so an invalid one is refused whatever k is (#14489);
    // only the pre-filter, which can run a query, waits for a k that needs it
    int efSearch = -1;
    int rerank = -1;
    Set<RID> allowedRIDs = null;
    String groupBy = null;
    int groupSize = 1;
    float maxDistance = Float.POSITIVE_INFINITY;
    FunctionOptions opts = null;

    if (params.length >= 4 && params[3] != null) {
      if (params[3] instanceof Map<?, ?> rawMap) {
        opts = new FunctionOptions(NAME, rawMap, OPTIONS);
        // -1 is the internal "unset" sentinel, so an explicit value below 1 is refused rather than read as the default (#14489)
        efSearch = readEfSearch(opts, NAME);
        // `rerank` is the number of candidates per requested neighbour that a PRODUCT (issue #10514) or BINARY (issue #10968)
        // index scores again on the stored vectors after walking its graph on its codes: absent is the default of the index,
        // 0 keeps the PQ scores
        rerank = opts.getInt("rerank", -1);
        if (opts.get("rerank") != null && rerank < 0)
          throw new CommandSQLParsingException(NAME + " rerank must be >= 0, got " + rerank);
        groupBy = opts.getString("groupBy", null);
        groupSize = opts.getInt("groupSize", 1);
        if (groupSize < 1)
          throw new CommandSQLParsingException(NAME + " groupSize must be >= 1, got " + groupSize);
        // Range-search gate (Tier 4 follow-up). Drop neighbors whose distance is strictly greater
        // than {@code maxDistance}; the result set may legitimately be smaller than {@code limit}
        // when the threshold is tight, which is the documented contract of a range-style query.
        // The check is a post-filter on top of the regular HNSW top-K - JVector's HNSW does not
        // expose a native range mode, so we still pay for the K candidates the index returns;
        // setting a generous {@code limit} alongside a tight {@code maxDistance} matches the
        // intent (radius search bounded by an outer cap).
        maxDistance = (float) opts.getDouble("maxDistance", Double.POSITIVE_INFINITY);
        if (Float.isNaN(maxDistance))
          throw new CommandSQLParsingException(NAME + " maxDistance must be a number, not NaN");
      } else
        efSearch = checkEfSearch(parseInteger(params[3], "efSearch"), NAME);
    }

    if (limit == 0)
      return new ArrayList<>(0);

    if (opts != null)
      allowedRIDs = parsePreFilter(opts.getList("filter"), opts.get("where"), NAME, context);

    // Parse the index specification: TYPE[property] or just index name
    final String specifiedTypeName;
    final String propertyName;
    final int bracketStart = indexSpec.indexOf('[');
    if (bracketStart > 0 && indexSpec.endsWith("]")) {
      specifiedTypeName = indexSpec.substring(0, bracketStart);
      propertyName = indexSpec.substring(bracketStart + 1, indexSpec.length() - 1);
    } else {
      // Assume it's just an index name
      final Schema schema = context.getDatabase().getSchema();
      // The name of a vector index over several labels (issue #11014) designates the per-type indexes it spans. They share the
      // similarity function, so their distances merge as the buckets of one index do. An index name is unique across the database,
      // so a name that is an index is not a logical one, and the walk of the types is paid only by a name that is not
      final List<TypeIndex> logical = schema.existsIndex(indexSpec) ? null : MultiTypeIndexes.resolve(schema, indexSpec);
      if (logical != null)
        return executeWithLogicalIndex(indexSpec, logical, key, limit, efSearch, rerank, allowedRIDs, groupBy, groupSize, maxDistance,
            context);

      final Index directIndex = schema.getIndexByName(indexSpec);
      if (directIndex instanceof TypeIndex typeIndex) {
        return executeWithTypeIndex(typeIndex, null, key, limit, efSearch, rerank, allowedRIDs, groupBy, groupSize, maxDistance, context);
      }
      throw new CommandSQLParsingException(
          "Index '" + indexSpec + "' is not a vector index (found: " + (directIndex != null ? directIndex.getClass().getSimpleName() : "null") + ")");
    }

    // Get the specified type
    final DocumentType specifiedType = context.getDatabase().getSchema().getType(specifiedTypeName);

    // Try to find index directly on the specified type first
    TypeIndex typeIndex = specifiedType.getPolymorphicIndexByProperties(propertyName);

    if (typeIndex == null) {
      throw new CommandSQLParsingException(
          "No vector index found on property '" + propertyName + "' for type '" + specifiedTypeName + "' or its parent types");
    }

    // Get the bucket IDs that belong to the specified type and of its sub-types (issue #8958): the parent spec is the cross-type search.
    // IntHashSet is zero-boxing - the contains() in executeWithTypeIndex runs once per bucket index per
    // vector query, and avoiding Integer boxing on every probe matters under sustained ANN workloads.
    IntHashSet allowedBucketIds = new IntHashSet();
    for (final Bucket bucket : specifiedType.getBuckets(true)) {
      allowedBucketIds.add(bucket.getFileId());
    }

    // Narrow the per-type bucket allow-list to the partition-pruned subset when the outer SELECT
    // already restricted to specific buckets via a WHERE on the partition key (issue #4087
    // follow-up). The function would otherwise enumerate every bucket sub-index even though the
    // outer query is logically constrained to one bucket; the intersection skips work AND keeps
    // results consistent with the WHERE.
    allowedBucketIds = narrowAllowedBucketIdsByPartitionHint(allowedBucketIds, specifiedTypeName, context);

    return executeWithTypeIndex(typeIndex, allowedBucketIds, key, limit, efSearch, rerank, allowedRIDs, groupBy, groupSize, maxDistance, context);
  }

  private Object executeWithLogicalIndex(final String name, final List<TypeIndex> members, final Object key, final int limit,
      final int efSearch, final int rerank, final Set<RID> allowedRIDs, final String groupBy, final int groupSize,
      final float maxDistance, final CommandContext context) {
    final List<LSMVectorIndex> vectorIndexes = new ArrayList<>();
    for (final TypeIndex member : members) {
      final var bucketIndexes = member.getIndexesOnBuckets();
      if (bucketIndexes == null || bucketIndexes.length == 0)
        throw new CommandSQLParsingException("Index '" + member.getName() + "' has no bucket indexes");
      VectorUtils.requireBucketIndexes(member, context.getDatabase(), null);
      final List<LSMVectorIndex> memberIndexes = VectorUtils.collectSubIndexesOnce(bucketIndexes, LSMVectorIndex.class, null);
      if (memberIndexes.isEmpty())
        throw new CommandSQLParsingException("Index '" + member.getName() + "' is not a vector index");
      vectorIndexes.addAll(memberIndexes);
    }
    if (vectorIndexes.isEmpty())
      throw new CommandSQLParsingException("Index '" + name + "' has no vector index left");

    // The read permission of every bucket searched, asked before any of them is
    SecurityHelper.checkReadOnIndexedBuckets(context.getDatabase(), vectorIndexes);

    // A filter that matched nothing is not "no filter" (issue #8959)
    if (allowedRIDs != null && allowedRIDs.isEmpty())
      return new ArrayList<>(0);

    return executeWithLSMVectorIndexes(vectorIndexes, key, limit, efSearch, rerank, allowedRIDs, groupBy, groupSize, maxDistance,
        context);
  }

  private Object executeWithTypeIndex(final TypeIndex typeIndex, final IntHashSet allowedBucketIds, final Object key,
      final int limit, final int efSearch, final int rerank, final Set<RID> allowedRIDs, final String groupBy,
      final int groupSize, final float maxDistance, final CommandContext context) {
    final var bucketIndexes = typeIndex.getIndexesOnBuckets();
    if (bucketIndexes == null || bucketIndexes.length == 0) {
      throw new CommandSQLParsingException("Index '" + typeIndex.getName() + "' has no bucket indexes");
    }

    VectorUtils.requireBucketIndexes(typeIndex, context.getDatabase(), allowedBucketIds == null ? null : allowedBucketIds::contains);

    // Filter bucket indexes if a specific type was requested, and visit each sub-index at most once. See
    // VectorUtils.collectSubIndexesOnce for why the same sub-index can be listed twice (issue #7057).
    final List<LSMVectorIndex> vectorIndexes = VectorUtils.collectSubIndexesOnce(bucketIndexes, LSMVectorIndex.class,
        allowedBucketIds == null ? null : allowedBucketIds::contains);

    if (vectorIndexes.isEmpty()) {
      if (allowedBucketIds != null) {
        throw new CommandSQLParsingException(
            "No vector index buckets found for the specified type. The index may have been created on a parent type.");
      }
      throw new CommandSQLParsingException(
          "Index '" + typeIndex.getName() + "' is not a vector index");
    }

    // The read permission of every bucket searched, asked before any of them is
    SecurityHelper.checkReadOnIndexedBuckets(context.getDatabase(), vectorIndexes);

    // Checked after the index is resolved, so a bad index spec stays loud. A filter that matched nothing is not "no filter":
    // no record can satisfy it (issue #8959)
    if (allowedRIDs != null && allowedRIDs.isEmpty())
      return new ArrayList<>(0);

    // Search across all matching vector indexes and merge results
    return executeWithLSMVectorIndexes(vectorIndexes, key, limit, efSearch, rerank, allowedRIDs, groupBy, groupSize, maxDistance, context);
  }

  /**
   * Search across multiple vector indexes and merge the results.
   * This is used when searching within a specific type that may have multiple buckets.
   * <p>
   * When {@code groupBy} is set, each index applies the {@code limit} / {@code groupSize} cap to its own
   * score-ordered search output, resuming the graph walk until it has {@code limit} distinct groups or runs
   * out of candidate budget (#5761), and the {@link GroupAdmissionState} below re-applies the same cap once
   * across every index so the caller never sees a {@code (limit + 1)}-th group. In between, a {@link GroupedTopUpPlanner}
   * asks an index that ranked an overall winner outside its own top {@code limit} for that winner's members, which it
   * would otherwise never have returned (issue #8002). Still best-effort: an index
   * whose nearest group is denser than its candidate budget returns fewer groups and counts the query in
   * {@code groupedSearchesShortOfLimit}, which is the signal to raise the index's {@code efSearch}. A short answer
   * for the other reason - the corpus or the allow-list simply has fewer than {@code limit} distinct groups to give,
   * which no beam width can change - counts in {@code groupedSearchesGroupsUnavailable} instead (issue #6559), so
   * the {@code efSearch} signal stays actionable rather than firing on every query over low-cardinality data.
   * <p>
   * Adding {@code groupBy} to a query changes how its rows are capped and nothing else about what the index can see:
   * both branches below are answered from the graph <em>and</em> the delta buffer of vectors written since it was
   * built. That is worth stating because it was not true until issue #6501 - the grouped branch skipped the buffer,
   * so the same query, index and instant returned recent writes without {@code groupBy} and hid them with it. Any
   * future divergence between the two branches on what is visible is a defect, not a tradeoff of grouping.
   * <p>
   * <b>Parameter sprawl</b> (8 positional args). Each new option that lands here adds another
   * parameter. The next addition should refactor to a {@code VectorSearchOptions} record - keeping
   * it positional for now to minimise the blast radius of the maxDistance / Tier 4 follow-ups.
   */
  private Object executeWithLSMVectorIndexes(final List<LSMVectorIndex> vectorIndexes, final Object key, final int limit,
      final int efSearch, final int rerank, final Set<RID> allowedRIDs, final String groupBy, final int groupSize,
      final float maxDistance, final CommandContext context) {
    // Get the query vector
    final float[] queryVector = extractQueryVector(key, vectorIndexes.getFirst(), context);

    // One bound for every pass and every index searched: the command's deadline and the termination of its statement,
    // honoured inside each search and while it waits for a graph build (issue #9896)
    final WorkGuard guard = WorkGuard.forCommand(context, NAME + "()");

    // Memory-budget guard for the grouped path (issue #4071): the per-group accounting is O(limit * groupSize)
    // per bucket, but we still reject pathological combinations (e.g. limit=10000, groupSize=10000 = 100M
    // candidates) so the search loop does not allocate arrays in the GiB range. Same shape (and exception text)
    // as the MVP cap so existing tests probing the boundary remain valid.
    if (groupBy != null && groupedFetchBudget(limit, groupSize) > MAX_FETCH_CANDIDATES)
      throw new CommandSQLParsingException(NAME + " over-fetch budget exceeded: limit=" + limit
          + ", groupSize=" + groupSize + " would require " + groupedFetchBudget(limit, groupSize)
          + " candidates (cap " + MAX_FETCH_CANDIDATES + "). Reduce limit or groupSize.");

    // A record deleted by a commit that overlaps the search can still be in the index's answer for a short while. The
    // non-grouped path asks for exactly `limit` candidates, so each such record would cost the caller a row (#9368).
    // When a stale candidate was skipped, the answer is short, and the index could have given more (a search that
    // returned fewer candidates than asked has nothing left), ask again with a wider fetch so a stale entry costs a
    // candidate and not an answer row. Bounded by MAX_FETCH_CANDIDATES.
    //
    // The grouped path has the same hole one level up (issue #9697), where `limit` is a group budget: each pass re-runs
    // the per-index grouped search and the #8002 second phase - see searchGroupedWithStaleTopUp.
    // The grouped top-up reads the stale RIDs of a pass, not their count, so the pass's counter is a scratch one
    if (groupBy != null)
      return searchGroupedWithStaleTopUp(limit, groupSize, MAX_FETCH_CANDIDATES,
          (fetchGroups, fetchGroupSize, staleRids) -> searchAndEmit(vectorIndexes, queryVector, limit, fetchGroups, efSearch, rerank,
              allowedRIDs, groupBy, fetchGroupSize, groupSize, maxDistance, context, guard, new int[1], staleRids, null));

    return VectorUtils.searchWithStaleTopUp(limit,
        (fetchK, staleSkipped, saturated) -> searchAndEmit(vectorIndexes, queryVector, limit, fetchK, efSearch, rerank, allowedRIDs,
            null, groupSize, groupSize, maxDistance, context, guard, staleSkipped, null, saturated));
  }

  /**
   * One search and emit pass. {@code fetchK} and {@code fetchGroupSize} size what the indexes are asked for: candidates
   * on the plain path, the group budget and the per-group cap on the grouped one. The answer is always capped at the
   * caller's own {@code limit} rows, or {@code limit} groups of {@code groupSize}. {@code saturated} is only tracked,
   * and only non-null, on the plain path.
   * {@code staleRids} is only non-null on the grouped path, where it receives every stale candidate the emit skips, so
   * the top-up can tell a candidate deleted since the last pass from one it already met (issue #10002).
   */
  private ArrayList<Object> searchAndEmit(final List<LSMVectorIndex> vectorIndexes, final float[] queryVector, final int limit,
      final int fetchK, final int efSearch, final int rerank, final Set<RID> allowedRIDs, final String groupBy,
      final int fetchGroupSize, final int groupSize, final float maxDistance, final CommandContext context, final WorkGuard guard,
      final int[] staleSkipped, final Set<RID> staleRids, final boolean[] saturated) {

    final BasicDatabase db = context.getDatabase();

    // One resolver for every search of this pass and for the emit below, so they all group a candidate the same way
    // and a record that changed under the search is caught at emit (issue #10002) - see GroupKeyMemo.
    final GroupKeyMemo groupKeyResolver = groupBy == null ? null : new GroupKeyMemo(db, groupBy);

    // Per-bucket fetch cap. The non-grouped path asks each bucket for {@code fetchK} candidates; the grouped path uses
    // {@code fetchK} as the distinct-group budget on each bucket (with {@code fetchGroupSize} members each) and relies on
    // the SQL-layer global GroupAdmissionState to reduce cross-bucket overlap.
    final List<Pair<RID, Float>> allNeighbors = new ArrayList<>();

    final GroupedTopUpPlanner planner =
        groupBy != null && vectorIndexes.size() > 1 ? new GroupedTopUpPlanner(fetchK, fetchGroupSize) : null;
    for (final LSMVectorIndex lsmIndex : vectorIndexes) {
      final List<Pair<RID, Float>> neighbors;
      if (groupBy == null)
        // A PRODUCT index walks its graph on the PQ codes and scores only the best candidates on the stored vectors, as BINARY
        // does (issue #10514); `rerank` absent is the rerankOversample of the index
        neighbors = lsmIndex.findNeighbors(queryVector, fetchK, efSearch, rerank, allowedRIDs, guard);
      else
        neighbors = lsmIndex.findNeighborsFromVectorGrouped(queryVector, fetchK, fetchGroupSize, efSearch, allowedRIDs,
            groupKeyResolver, guard);
      allNeighbors.addAll(neighbors);
      if (saturated != null && neighbors.size() >= fetchK)
        saturated[0] = true;
      if (planner != null) {
        final List<RID> rids = new ArrayList<>(neighbors.size());
        final float[] values = new float[neighbors.size()];
        final List<Object> keys = new ArrayList<>(neighbors.size());
        for (int i = 0; i < neighbors.size(); i++) {
          final RID rid = neighbors.get(i).getFirst();
          rids.add(rid);
          values[i] = -neighbors.get(i).getSecond(); // the planner ranks higher-is-better
          keys.add(groupKeyResolver.apply(rid));
        }
        planner.addSource(rids, values, keys, true);
      }
    }

    // Second phase over several indexes (issue #8002). Each index answered with ITS nearest `limit` groups, which
    // settles the winners overall but not their members: an index that ranked a winner outside its own top `limit` may
    // still hold members of it, and never returned them. The planner names the indexes that may, for which winners,
    // and beyond what distance nothing they hold could matter; it asks none in the common case.
    if (planner != null)
      for (final GroupedTopUpPlanner.TopUp topUp : planner.plan())
        allNeighbors.addAll(vectorIndexes.get(topUp.source())
            .findNeighborsFromVectorForGroups(queryVector, topUp.groupKeys(), fetchGroupSize, efSearch, allowedRIDs,
                groupKeyResolver, -topUp.floor(), guard));

    // Sort by distance (ascending - closer is better for similarity search)
    allNeighbors.sort(Comparator.comparing(Pair::getSecond));

    final ArrayList<Object> result = new ArrayList<>();
    final GroupAdmissionState groups = groupBy != null ? new GroupAdmissionState(limit, groupSize) : null;
    // One record, one row. This list is the concatenation of one search per index, so a record offered by more than
    // one of them would otherwise take two of the caller's `limit` slots - and, under groupBy, two slots of its own
    // group's cap (issue #7057). The list is already sorted, so the sighting kept is the nearest one.
    //
    // Sized from the candidates actually fetched, never from `limit`. On the non-grouped path `limit` is the raw
    // caller-supplied k, checked only for `<= 0` - the MAX_FETCH_CANDIDATES budget above guards the grouped path
    // alone. RidHashSet allocates an int[] and a long[] of the next power of two up front, so sizing off k would
    // let `vector.neighbors(idx, v, 100000000)` claim ~1.5GB before looking at a single record, and a k near
    // Integer.MAX_VALUE would overflow the rounding to a negative capacity and throw NegativeArraySizeException.
    // That is the hazard issue #5924 already closed one layer down, where findNeighborsFromVector clamps k against
    // the real candidate count; allNeighbors.size() is that clamp having already happened, per index and summed.
    final RidHashSet emitted = new RidHashSet(Math.min(limit, allNeighbors.size()));

    // Issue #10973: a row whose record nothing reads (SELECT @rid, distance FROM (SELECT expand(...))) is made without reading
    // it, see deferredRecordReads. The grouped path reads the group key of every row, so it reads the record anyway
    final LSMVectorIndex[] deferring = groupBy == null ? deferredRecordReads(db, vectorIndexes) : null;

    for (final Pair<RID, Float> neighbor : allNeighbors) {
      // Stop conditions:
      //   - groupBy unset: stop once we collected `limit` rows
      //   - groupBy set: stop once `limit` groups have been filled to groupSize
      if (groupBy == null) {
        if (result.size() >= limit)
          break;
      } else if (groups.isFull()) {
        break;
      }

      // Range gate. allNeighbors is already sorted by distance ascending, so once we observe the
      // first neighbor whose distance exceeds maxDistance, every following one will too - break
      // the whole loop instead of just continuing.
      if (neighbor.getSecond() > maxDistance)
        break;

      final RID rid = neighbor.getFirst();
      if (!emitted.add(rid))
        continue;

      final ScoredRecordRow row = neighbourRow(db, neighbor, deferringIndexOf(rid, deferring));
      if (row == null) {
        // Skip records that no longer exist in the bucket (issue #3717).
        // This can happen when the vector index has stale entries pointing to deleted records,
        // e.g., after crash recovery, backup restore, or index/storage inconsistencies. A deferred row only lands here when the
        // index itself no longer holds the vector: one the bucket lost behind its back is emitted (see deferredRecordReads).
        // So does a record that is there but is not the one the search ranked: it took the RID since (issue #15392).
        staleSkipped[0]++;
        if (staleRids != null)
          staleRids.add(rid);
        // The record that is there took the RID and has a vector of its own: a new pass ranks it by that one, whatever the
        // index had left to give
        if (saturated != null && LSMVectorIndex.followRankedRecord(neighbor) == null && LSMVectorIndex.canBeRankedAgain(neighbor))
          saturated[0] = true;
        continue;
      }

      if (groupBy != null) {
        final Object groupKey = readNestedField(row.getRecord(), groupBy);
        // A commit since the search ranked it updated the field, or gave the RID to a record it inserted (issue
        // #10002): the row would open a group the searches never filled, so it costs a candidate, as a deleted one does
        if (!groupKeyResolver.rankedUnder(rid, groupKey)) {
          staleSkipped[0]++;
          if (staleRids != null)
            staleRids.add(rid);
          continue;
        }
        if (!groups.admit(groupKey))
          continue;
      }

      // The row exposes the record's properties so they are accessible in outer queries after expand() (e.g., SELECT
      // name, distance FROM (SELECT expand(...))), reading them off the record on demand (issue #10129)
      result.add(row);
    }

    return result;
  }

  /**
   * The indexes whose rows are made without reading their record (issue #10973), at the position of each in
   * {@code vectorIndexes}, or null when none is. A row reads its record on the first property asked of it
   * ({@link ScoredRecordRow}), so a query that projects only {@code @rid}, {@code @type} and the distance reads no record at
   * all: on a quantized index (INT8, BINARY, PRODUCT) the walk scores the codes and touches no document either, and the
   * record read was the whole page footprint of the search.
   * <p>
   * The read was also how a row learned that its record is gone. A deferred row asks the index instead
   * ({@link LSMVectorIndex#hasLiveVector}), which a committed delete updates in the same commit, so a delete that overlaps
   * the search still costs a candidate and not an answer row (issue #9368). What only the read can see is a record removed
   * from its bucket behind the index's back (a crash, a restore): such a row is answered with no properties, as the Java API
   * answers its RID, until {@code REBUILD INDEX} repairs the index. It is a row of the answer like any other, so it takes one
   * of the {@code limit} places and the answer holds one real neighbour fewer for each such row (issue #11202): knowing the
   * record is gone before the row is emitted means reading its page, which is the whole cost the deferral removes, so the
   * index is repaired instead of probed, as a ghost edge is (#10463). The first property read that finds the record gone
   * reports it ({@link StaleVectorEntryReporter}), naming the repair, when the index still holds the vector: a delete committed
   * between the search and the read takes the vector out of the index too, and is no damage.
   * <p>
   * A delete committed between the search and the read can also free the RID for an insert that commits before the read, and the
   * read then loads the inserted record (issue #14881). The neighbour the search answers remembers the vector it was scored by, and
   * the row asks once after its first read whether that vector is still the record's ({@link LSMVectorIndex#isStillRanked}): a
   * record that took the RID has a vector of its own, and the row answers no property, as for a delete, rather than the properties
   * of another record next to the distance of the one ranked. The question starts at the search, not at the row (issue #15392): a
   * record that took the RID between the two is no row of the answer (it costs a candidate, as a committed delete does), whether
   * its record is read later or when the row is made ({@link LSMVectorIndex#followRankedRecord}). A compaction in between
   * renumbers the vector, and the question follows it.
   * <p>
   * The record is read as before where reading it does more than load it: a read listener or trigger on the database or on the
   * type sees (and can veto) every record the search hands out, and an index the calling transaction wrote to answers its own
   * rows from the transaction, not from the committed locations. The permission to read the buckets is asked before they are
   * searched ({@link SecurityHelper#checkReadOnIndexedBuckets}), and again by {@link #neighbourRow} for each row it makes,
   * as the read did, since no read will ask it for a row that is never loaded.
   * <p>
   * A commit puts its vectors in the index before it publishes its record pages, so a vector the search answers can be of a record
   * that cannot be read yet (issue #13323), and a row made without the read would answer it with no properties. The record of such a
   * row is read when the row is made, see {@link #neighbourRow}: only the rows of a commit in flight, every other row is still
   * handed on unread.
   * <p>
   * The record is read as well for an index that a replicated entry is being applied to ({@link LSMVectorIndex#hasReplicatedApplyInFlight},
   * issue #13369): the entry's pages reach the read cache one by one, so a vector the search answers can be of a record the entry has not
   * written yet, or already removed, which only the read tells from a record that is there. Read now, such a record is no row of the answer
   * (it costs a candidate, as a committed delete does). The question is asked after the searches, so a vector found of an entry that
   * concluded since is found published.
   */
  private static LSMVectorIndex[] deferredRecordReads(final BasicDatabase db, final List<LSMVectorIndex> vectorIndexes) {
    if (!(db instanceof DatabaseInternal database) || !(database.getEvents() instanceof RecordEventsRegistry events)
        || events.hasBeforeReadListeners() || events.hasAfterReadListeners() || SecurityHelper.hasFineGrainedReadRules(database))
      return null;

    LSMVectorIndex[] deferring = null;
    for (int i = 0; i < vectorIndexes.size(); i++) {
      final LSMVectorIndex index = vectorIndexes.get(i);
      final int bucketId = index.getAssociatedBucketId();
      if (bucketId < 0 || index.isWrittenByCurrentTransaction() || index.hasReplicatedApplyInFlight())
        continue;
      if (!(database.getSchema().getTypeByBucketId(bucketId) instanceof LocalDocumentType type) || type.hasBeforeReadListeners()
          || type.hasAfterReadListeners())
        continue;
      if (deferring == null)
        deferring = new LSMVectorIndex[vectorIndexes.size()];
      deferring[i] = index;
    }
    return deferring;
  }

  /** The index of {@code deferring} that defers the read of {@code rid}'s record, or null when the record is read now. */
  private static LSMVectorIndex deferringIndexOf(final RID rid, final LSMVectorIndex[] deferring) {
    if (deferring != null)
      for (final LSMVectorIndex index : deferring)
        if (index != null && index.getAssociatedBucketId() == rid.getBucketId())
          return index;
    return null;
  }

  /**
   * The row of a neighbour, its record read now unless {@code deferredBy} defers the read (see {@link #deferredRecordReads}), or null
   * when the record is gone, or is no longer the one the search ranked.
   */
  private static ScoredRecordRow neighbourRow(final BasicDatabase db, final Pair<RID, Float> neighbor, final LSMVectorIndex deferredBy) {
    final RID rid = neighbor.getFirst();
    final float distance = neighbor.getSecond();
    try {
      if (deferredBy == null)
        return rankedRow(new ScoredRecordRow((Document) db.lookupByRID(rid, true), DISTANCE, distance), neighbor);
      // The check the read makes (LocalBucket.getRecord), for a row that is made without it
      ((DatabaseInternal) db).checkPermissionsOnFile(rid.getBucketId(), SecurityDatabaseUser.ACCESS.READ_RECORD);
      // A record whose vector a commit in flight put may not be published yet (issue #13323): read now, one that cannot be read is no
      // row of the answer (it costs a candidate, as a committed delete does). Asked first: once the commit concludes the mark goes, after
      // the pages are published or the vector is taken back, so the vector of an unmarked record is live only when the record is there
      if (deferredBy.isPutByCommitInFlight(rid))
        return rankedRow(new ScoredRecordRow((Document) db.lookupByRID(rid, true), DISTANCE, distance, deferredBy, null), neighbor);
      // The record the search ranked, not whichever the RID names now: a delete and an insert since the search can have given the
      // RID to another record (issue #15392). One an update re-embedded since is still the record ranked (issue #13229), and
      // the row asks its first read about the vector it has now
      final Pair<RID, Float> ranked = LSMVectorIndex.followRankedRecord(neighbor);
      if (ranked == null)
        return null;
      // Under REPEATABLE_READ the lookup reads the record all the same, and a record that is gone throws as it always did. A record read
      // now is asked now, and has nothing to ask later (issue #14881)
      final Document record = (Document) db.lookupByRID(rid, false);
      return ((BaseRecord) record).getBuffer() == null ?
          new ScoredRecordRow(record, DISTANCE, distance, deferredBy, ranked) :
          rankedRow(new ScoredRecordRow(record, DISTANCE, distance, deferredBy, null), neighbor);
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  /**
   * {@code row}, whose record was read when it was made, or null when the record read is not the one the search ranked: it took
   * the RID of {@code neighbor} since the search scored its vector (issue #15392). Asked after the read, see
   * {@link LSMVectorIndex#followRankedRecord}.
   */
  private static ScoredRecordRow rankedRow(final ScoredRecordRow row, final Pair<RID, Float> neighbor) {
    return LSMVectorIndex.followRankedRecord(neighbor) != null ? row : null;
  }

  /**
   * Extract query vector from the key parameter. Accepts {@code float[]}, {@code byte[]}
   * (INT8-encoded, dequantized via {@link VectorUtils#dequantizeInt8ToFloat}), {@code double[]},
   * arrays/lists of numbers, or a vertex-id string whose stored vector property is read back and
   * converted - the property may itself be {@code byte[]} when the index uses INT8 encoding.
   */
  private float[] extractQueryVector(final Object key, final LSMVectorIndex lsmIndex, final CommandContext context) {
    // Vertex-id lookup path: if the key is a string and not a literal vector, fetch the stored vector property.
    if (key instanceof String keyStr) {
      final String typeName = lsmIndex.getTypeName();
      final String vectorProperty = lsmIndex.getPropertyNames().getFirst();
      final String idProperty = lsmIndex.getIdPropertyName();

      Object stored = null;
      // Shared with db.index.vector.queryNodes, the Cypher entry point onto this same lookup (issue #8097).
      try (final ResultSet rs = context.getDatabase().query("sql",
          buildVectorByIdLookup(typeName, vectorProperty, idProperty), keyStr)) {
        if (rs.hasNext()) {
          final var result = rs.next();
          stored = result.getProperty(vectorProperty);
        }
      }

      if (stored == null)
        throw new CommandSQLParsingException("Could not find vertex with key '" + keyStr + "' or extract vector");

      // Encoding-aware: a byte[] property is only valid when the index is INT8-encoded.
      try {
        return VectorUtils.toFloatArray(stored, lsmIndex.getMetadata().encoding);
      } catch (final IllegalArgumentException e) {
        throw new CommandSQLParsingException("Could not extract vector for key '" + keyStr + "': " + e.getMessage());
      }
    }

    // Direct query vector. Allow byte[] as a query when the target index uses INT8 encoding.
    try {
      return VectorUtils.toFloatArray(key, lsmIndex.getMetadata().encoding);
    } catch (final IllegalArgumentException e) {
      throw new CommandSQLParsingException("Unsupported query vector type: " + key.getClass().getSimpleName());
    }
  }

  public String getSyntax() {
    return NAME + "(<index-name>, <key-or-vector>, <k>[, <efSearch> | "
        + "{ efSearch: <int>, filter: [<rid>, ...], where: { <property>: <value>, ... } | '<condition>', groupBy: <field>, "
        + "groupSize: <int>, maxDistance: <float>, rerank: <int> }]); rerank: PRODUCT and BINARY indexes only, "
        + "ignored with groupBy and for other quantizations";
  }
}
