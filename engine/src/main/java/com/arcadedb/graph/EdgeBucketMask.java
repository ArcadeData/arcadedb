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
package com.arcadedb.graph;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.LocalEdgeType;

import java.util.Arrays;
import java.util.List;

/**
 * The set of edge buckets a type-filtered edge-list walk accepts (issue #8417). A filtered walk builds one per hop (one
 * per stripe on a super-node) and consults it once per entry of the list, so it has to be cheap on both counts.
 * <p>
 * Two shapes, picked by the span between the lowest and highest requested bucket id:
 * <ul>
 * <li>a span up to {@link #MAX_DENSE_SPAN}: a {@code boolean[]} over that span, offset by the lowest id - one array
 * read per entry. This is the common case: a type's own buckets are created together and get adjacent ids.</li>
 * <li>a wider span: the sorted bucket ids, binary-searched. Bucket ids are never reused, so a polymorphic type whose
 * subtype was created much later can span thousands of unrelated buckets, and a dense mask over that would cost a
 * multi-kilobyte allocation on every hop for a handful of buckets.</li>
 * </ul>
 */
public final class EdgeBucketMask {
  /** Widest span, in bucket ids, still served by the dense mask: at most this many bytes allocated per hop. */
  static final int MAX_DENSE_SPAN = 1024;

  private final int       firstBucketId;
  private final int       lastBucketId;
  private final boolean[] dense;
  private final int[]     sorted;
  // THE BUCKET LIST OF A TYPE THIS MASK WAS BUILT FROM, SEE ofBucketList(): null FOR A MASK BUILT FROM IDS
  private final List<?>   source;

  // #15819: SET FOR A DATABASE WITH LINKS. null TYPES ACCEPT ANY EDGE
  private final    DatabaseInternal linkedFrom;
  private final    String[]         linkedTypes;
  private final    boolean          any;
  private volatile long             lastLinked;

  /** The mask {@code local}, null when no type of the database matches, that accepts the edges of the linked databases too. */
  private EdgeBucketMask(final DatabaseInternal database, final String[] edgeTypes, final EdgeBucketMask local) {
    this.linkedFrom = database;
    this.any = edgeTypes == null || edgeTypes.length == 0;
    this.linkedTypes = any ? null : edgeTypes;
    this.firstBucketId = any ? 0 : local != null ? local.firstBucketId : 0;
    this.lastBucketId = any ? RID.MAX_LINK_BUCKET : local != null ? local.lastBucketId : -1;
    this.dense = local != null ? local.dense : null;
    this.sorted = local != null ? local.sorted : null;
    this.source = null;
  }

  private EdgeBucketMask(final int firstBucketId, final int lastBucketId, final boolean[] dense, final int[] sorted,
      final List<?> source) {
    this.firstBucketId = firstBucketId;
    this.lastBucketId = lastBucketId;
    this.dense = dense;
    this.sorted = sorted;
    this.source = source;
    this.linkedFrom = null;
    this.linkedTypes = null;
    this.any = false;
  }

  /**
   * Builds the mask of the buckets of the given edge types, subtypes included. Names that do not resolve to an edge
   * type are skipped. Returns {@code null} when nothing is left to match.
   */
  public static EdgeBucketMask of(final DatabaseInternal database, final String[] edgeTypes) {
    if (DatabaseLinks.hasLinks(database))
      // #15819: THE LIST CAN HOLD EDGES OF A LINKED DATABASE, IN BUCKETS THE SCHEMA DOES NOT KNOW
      return new EdgeBucketMask(database, edgeTypes, edgeTypes == null || edgeTypes.length == 0 ? null : ofLocal(database, edgeTypes));
    return ofLocal(database, edgeTypes);
  }

  private static EdgeBucketMask ofLocal(final DatabaseInternal database, final String[] edgeTypes) {
    if (edgeTypes.length == 1) {
      // ONE TYPE, THE COMMON CASE: THE MASK THE TYPE KEEPS, SO A HOP BUILDS NOTHING (#11007)
      final EdgeType type = edgeTypeOf(database, edgeTypes[0]);
      if (type instanceof LocalEdgeType localType)
        return localType.getPolymorphicBucketMask();
    }

    // ONE SCHEMA LOOKUP PER TYPE: THE (CACHED) BUCKET LISTS ARE KEPT FROM THE FIRST PASS AND UNBOXED ONCE
    final List<?>[] perType = new List<?>[edgeTypes.length];
    int total = 0;
    for (int t = 0; t < edgeTypes.length; t++) {
      final List<Integer> bucketIds = bucketIdsOf(database, edgeTypes[t]);
      perType[t] = bucketIds;
      if (bucketIds != null)
        total += bucketIds.size();
    }

    if (total == 0)
      return null;

    final int[] ids = new int[total];
    int count = 0;
    for (final List<?> bucketIds : perType)
      if (bucketIds != null)
        for (final Object bucketId : bucketIds)
          ids[count++] = (Integer) bucketId;
    return ofBucketIds(ids);
  }

  /**
   * Builds the mask over the given bucket ids, which it sorts in place. Returns {@code null} for none or a negative id.
   * The ids need not be edge buckets: a count that filters the far end of an entry by the vertex buckets of a label
   * uses the same mask on the vertex bucket the entry carries (issue #9539).
   */
  public static EdgeBucketMask ofBucketIds(final int[] ids) {
    return ofBucketIds(ids, null);
  }

  /**
   * The mask over a type's bucket list, which the type keeps for every walk (see {@link LocalEdgeType#getPolymorphicBucketMask()})
   * until {@link #isBuiltFrom} says the list it was built from has been replaced. The type replaces the list, it never changes
   * it in place, so the identity of the list is its version. Returns {@code null} for an empty list.
   */
  public static EdgeBucketMask ofBucketList(final List<Integer> bucketIds) {
    final int[] ids = new int[bucketIds.size()];
    for (int i = 0; i < ids.length; i++)
      ids[i] = bucketIds.get(i);
    return ofBucketIds(ids, bucketIds);
  }

  /** Whether this mask was built by {@link #ofBucketList} from this very list. */
  public boolean isBuiltFrom(final List<?> bucketIds) {
    // IDENTITY, NOT equals(): THE LIST'S IDENTITY IS ITS VERSION, AND COMPARING THE ELEMENTS WOULD COST WHAT THE CACHE SAVES
    return source == bucketIds; // NOPMD: the identity of the list is its version
  }

  private static EdgeBucketMask ofBucketIds(final int[] ids, final List<?> source) {
    if (ids.length == 0)
      return null;
    Arrays.sort(ids);

    final int min = ids[0];
    final int max = ids[ids.length - 1];
    if (min < 0)
      return null;

    if (max - min < MAX_DENSE_SPAN) {
      final boolean[] dense = new boolean[max - min + 1];
      for (final int id : ids)
        dense[id - min] = true;
      return new EdgeBucketMask(min, max, dense, null, source);
    }
    return new EdgeBucketMask(min, max, null, ids, source);
  }

  /**
   * True if an entry whose edge lives in this bucket belongs to one of the requested types. Takes a {@code long}
   * because that is what the segment's VLQ decoding returns: narrowing it to {@code int} before the range check would
   * let a corrupted, out-of-range number wrap into a valid bucket id.
   */
  public boolean matches(final long bucketId) {
    if (bucketId < firstBucketId || bucketId > lastBucketId)
      // A LINKED BUCKET IS STORED AS A NUMBER BELOW -1, AND SOME WALKS HAVE CONVERTED IT ALREADY
      return linkedFrom != null && (bucketId < -1 || bucketId > RID.MAX_LINK_BUCKET) && matchesLinked(RID.fromStoredBucketId(bucketId));
    if (any)
      return true;
    if (dense != null)
      return dense[(int) (bucketId - firstBucketId)];
    return Arrays.binarySearch(sorted, (int) bucketId) >= 0;
  }

  private boolean matchesLinked(final int bucketId) {
    // THE ENTRIES OF A LIST ARE MOSTLY OF ONE BUCKET: THE LAST ANSWER IS KEPT, IN ONE FIELD AS THE MASK CAN BE SHARED BY THREADS
    final long last = lastLinked;
    if (last >>> 1 == bucketId)
      return (last & 1) == 1;
    final boolean matches = DatabaseLinks.matchesLinkedEdge(linkedFrom, bucketId, linkedTypes);
    lastLinked = (long) bucketId << 1 | (matches ? 1 : 0);
    return matches;
  }

  /** True for the one-array-read shape, false for the binary-searched one. */
  boolean isDense() {
    return dense != null;
  }

  private static List<Integer> bucketIdsOf(final DatabaseInternal database, final String typeName) {
    final EdgeType type = edgeTypeOf(database, typeName);
    // CACHED BY THE TYPE, NOT BUILT: CALLING IT ONCE PER PASS COSTS NOTHING
    return type != null ? type.getBucketIds(true) : null;
  }

  private static EdgeType edgeTypeOf(final DatabaseInternal database, final String typeName) {
    if (!database.getSchema().existsType(typeName))
      return null;

    // A vertex or document type sharing the name of the requested edge type cannot match any edge:
    // skip it like a non-existent type instead of failing with a ClassCastException (issue #5194)
    return database.getSchema().getType(typeName) instanceof EdgeType type ? type : null;
  }
}
