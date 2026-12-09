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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.index.vector.LSMVectorIndex;

import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * One output row of a vector search function ({@code vector.neighbors}, {@code vector.fuse}, {@code vector.rerank}, ...):
 * the record, its {@code @rid} and {@code @type}, every property of the record, and the row's score under
 * {@code scoreKey}.
 * <p>
 * It answers what the {@code LinkedHashMap} these functions used to build answers - same values, same order, the score
 * and {@code @rid}/{@code @type} overriding a record property of the same name, the {@code record} key aside (see below) -
 * but reads the record's properties on demand instead of copying all of them up front (issue #10129). A consumer that only wants the record,
 * the RID or the score, such as {@code vector.rerank} over {@code vector.fuse}, therefore no longer pays for copying
 * every property (an embedding and a passage of text, typically) of every candidate. {@code expand()} wraps the row as
 * the content of a {@code ResultInternal} without copying it, so the outer query reads the properties it projects
 * straight off the record.
 * <p>
 * Enumerating the row ({@link #entrySet()}, {@link #size()}, {@code SELECT *}, JSON serialization) or writing to it
 * builds the eager copy once and answers from it afterwards, so a write lands on the row and never on the record.
 * Until then the property values are those of the record at the time they are read, not at the time the row was made.
 * <p>
 * The {@code record} key is answered by {@link #get} and {@link #containsKey} but never enumerated (issue #10898): the
 * flattened properties, {@code @rid} and {@code @type} already are the record, so {@code SELECT expand(...)} and the JSON of a
 * row carried every property twice - the embedding and the passage, the largest ones, included. A projection, a
 * {@code record.name} path, a re-ranker and any caller that asks for the key still get the record. A record property named
 * {@code record}, or a value written under the key, is a real entry and is enumerated.
 * <p>
 * The record itself can be one whose content is not read yet (issue #10973, see {@code SQLFunctionVectorNeighbors}): its
 * {@code @rid} and {@code @type} are answered without reading it, and the first property asked of the row reads it. A record
 * found gone by that read (removed from its bucket behind the index's back) answers no property, rather than failing the
 * query that asked, and is reported by {@link StaleVectorEntryReporter} (issue #11202). A record that took the RID of the one ranked
 * since the search (a delete freed it, an insert took it) is the record of another vector: found so by the first read, it answers no
 * property, as a deleted one does, and the {@code record} key answers null (issue #14881), in the eager copy too, where it is then an
 * entry, so a copy of the row carries the verdict to whoever reads it (the vector search service). An update that gave the record
 * another vector since the search is answered the same way: the distance is no longer that of the record's vector.
 */
final class ScoredRecordRow extends AbstractMap<String, Object> {
  static final         String RECORD = "record";
  private static final String RID    = "@rid";
  private static final String TYPE   = "@type";

  private final Document                      record;
  private final String                        scoreKey;
  private final Object                        score;
  private final LSMVectorIndex                deferredBy;
  private       LinkedHashMap<String, Object> materialized;
  // set once the `record` key was removed from the row: it no longer answers the record
  private       boolean                       recordKeyRemoved;
  // set once a read found the record gone (issue #11202), or replaced by one that took its RID (issue #14881)
  private       boolean                       recordGone;
  // the ids of the vectors the index held for the RID when the row was made, compared once after the first read; null when the
  // record was read when the row was made, or once compared (issue #14881)
  private       int[]                         rankedVectorIds;
  // the numbering rankedVectorIds are in (LSMVectorIndex.vectorIdNumbering): a compaction renumbers every id (issue #5870). Dropped
  // with the ids once compared, so a row holds no location index past its first read. Plain fields: a row is read by one thread
  private       Object                        rankedNumbering;
  private       boolean                       recordReplaced;

  ScoredRecordRow(final Document record, final String scoreKey, final float score) {
    this(record, scoreKey, score, null, null, null);
  }

  /**
   * @param deferredBy      the vector index that made this row without reading its record (issue #10973), asked whether it still
   *                        holds the vector when the record turns out to be gone; null for a row whose record was read when it was made
   * @param rankedVectorIds the ids {@code deferredBy} held for the RID when the row was made ({@link LSMVectorIndex#liveVectorIdsOf}),
   *                        compared after the first read of a record that is not read yet; null when there is nothing to compare
   * @param rankedNumbering the numbering of {@code rankedVectorIds} ({@link LSMVectorIndex#vectorIdNumbering}), taken before them
   */
  ScoredRecordRow(final Document record, final String scoreKey, final float score, final LSMVectorIndex deferredBy,
      final int[] rankedVectorIds, final Object rankedNumbering) {
    this.record = record;
    this.scoreKey = scoreKey;
    this.score = score;
    this.deferredBy = deferredBy;
    this.rankedVectorIds = deferredBy != null ? rankedVectorIds : null;
    this.rankedNumbering = this.rankedVectorIds != null ? rankedNumbering : null;
  }

  /**
   * The record this row was built from, whatever a write to the row's {@code record} key did since.
   */
  Document getRecord() {
    return record;
  }

  @Override
  public Object get(final Object key) {
    if (materialized != null) {
      final Object value = materialized.get(key);
      return value != null || materialized.containsKey(key) || !isRecordKey(key) ? value : rankedRecordOrNull();
    }
    if (!(key instanceof String name))
      return null;
    if (name.equals(scoreKey))
      return score;
    if (name.equals(RID))
      return record.getIdentity();
    if (name.equals(TYPE))
      return record.getTypeName();
    if (name.equals(RECORD))
      // a property of the same name wins over the record, as it did in the eager copy. has() reads the record, so one replaced
      // since the search is known as such here and not handed on (issue #14881)
      return has(RECORD) ? property(RECORD) : rankedRecordOrNull();
    return property(name);
  }

  @Override
  public boolean containsKey(final Object key) {
    if (materialized != null)
      return materialized.containsKey(key) || isRecordKey(key);
    if (!(key instanceof String name))
      return false;
    return name.equals(scoreKey) || name.equals(RID) || name.equals(TYPE) || name.equals(RECORD) || has(name);
  }

  @Override
  public boolean isEmpty() {
    // never empty: the record, @rid, @type and the score are always there
    return materialized != null && materialized.isEmpty();
  }

  @Override
  public int size() {
    return materialize().size();
  }

  @Override
  public Set<Entry<String, Object>> entrySet() {
    return materialize().entrySet();
  }

  @Override
  public Set<String> keySet() {
    return materialize().keySet();
  }

  @Override
  public Collection<Object> values() {
    return materialize().values();
  }

  @Override
  public Object put(final String key, final Object value) {
    return materialize().put(key, value);
  }

  @Override
  public Object remove(final Object key) {
    final LinkedHashMap<String, Object> copy = materialize();
    if (!RECORD.equals(key))
      return copy.remove(key);
    // whether the key held a real entry or only answered the record, it answers nothing once removed
    final boolean answeredTheRecord = isRecordKey(key) && !copy.containsKey(RECORD);
    recordKeyRemoved = true;
    return answeredTheRecord ? rankedRecordOrNull() : copy.remove(key);
  }

  @Override
  public void putAll(final Map<? extends String, ?> m) {
    materialize().putAll(m);
  }

  @Override
  public void clear() {
    materialize().clear();
    recordKeyRemoved = true;
  }

  /**
   * True for the {@code record} key while it still answers the record without being an entry of the eager copy.
   */
  private boolean isRecordKey(final Object key) {
    return !recordKeyRemoved && RECORD.equals(key);
  }

  /** A property of the record, or null when the record is gone (see the class javadoc). */
  private Object property(final String name) {
    if (recordGone)
      return null;
    try {
      final Object value = record.get(name);
      return isTheRankedRecord() ? value : null;
    } catch (final RecordNotFoundException e) {
      recordFoundGone();
      return null;
    }
  }

  private boolean has(final String name) {
    if (recordGone)
      return false;
    try {
      final boolean has = record.has(name);
      return isTheRankedRecord() && has;
    } catch (final RecordNotFoundException e) {
      recordFoundGone();
      return false;
    }
  }

  /** The record, or null once a read found it replaced by one that took its RID (issue #14881). */
  private Document rankedRecordOrNull() {
    return recordReplaced ? null : record;
  }

  /**
   * Whether the record just read is the one the search ranked (issue #14881). Asked once, after the first read: the read pins the
   * content, and a delete takes the ids of its record out of the index in its own commit, so ids still live after the read prove the
   * read found the record ranked. A record that took the RID since has ids of its own. A publication of the locations since the row
   * was made (a compaction renumbers every id) leaves ids of two numberings, which tell nothing: the row keeps what it read, as before
   * the check. The numbering is read after the ids compared, see {@link LSMVectorIndex#vectorIdNumbering}.
   */
  private boolean isTheRankedRecord() {
    final int[] ranked = rankedVectorIds;
    if (ranked == null)
      return true;
    final Object numbering = rankedNumbering;
    rankedVectorIds = null;
    rankedNumbering = null;
    final int[] live = deferredBy.liveVectorIdsOf(record.getIdentity());
    if (deferredBy.vectorIdNumbering() != numbering || Arrays.equals(live, ranked))
      return true;
    recordGone = true;
    recordReplaced = true;
    return false;
  }

  /**
   * Never looked up again: each lookup of a record that is gone is a page read for nothing. Reported once per row, and only when the
   * index that deferred the read still holds the vector: a delete committed since the search took it out of the index as well, which
   * is no damage to report.
   */
  private void recordFoundGone() {
    // Deleted by the open transaction, not gone: the committed index still holds the vector until the commit, and a rollback
    // brings the record back, so the row neither reports nor stops reading it
    if (deletedInOpenTransaction())
      return;
    recordGone = true;
    if (deferredBy != null && deferredBy.hasLiveVector(record.getIdentity()))
      StaleVectorEntryReporter.reportMissingRecord(record);
  }

  private boolean deletedInOpenTransaction() {
    if (!(record.getDatabase() instanceof DatabaseInternal database))
      return false;
    final TransactionContext transaction = database.getTransactionIfExists();
    return transaction != null && transaction.isActive() && transaction.isDeletedInTransaction(record.getIdentity());
  }

  private LinkedHashMap<String, Object> materialize() {
    if (materialized == null) {
      Set<String> names = Set.of();
      if (!recordGone)
        try {
          names = record.getPropertyNames();
          if (!isTheRankedRecord())
            names = Set.of();
        } catch (final RecordNotFoundException e) {
          recordFoundGone();
        }
      final LinkedHashMap<String, Object> copy = new LinkedHashMap<>(names.size() + 5);
      for (final String prop : names)
        copy.put(prop, property(prop));
      copy.put(RID, record.getIdentity());
      copy.put(TYPE, record.getTypeName());
      copy.put(scoreKey, score);
      if (recordReplaced)
        // an entry, unlike the record of a row read as ranked: a copy of the row keeps answering null for it (issue #14881)
        copy.put(RECORD, null);
      materialized = copy;
    }
    return materialized;
  }
}
