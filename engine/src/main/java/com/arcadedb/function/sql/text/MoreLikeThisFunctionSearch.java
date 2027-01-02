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
package com.arcadedb.function.sql.text;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexCursorEntry;
import com.arcadedb.index.TempIndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.fulltext.FullTextSearch;
import com.arcadedb.index.fulltext.MoreLikeThisConfig;
import com.arcadedb.index.fulltext.MoreLikeThisRecordCheck;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.security.SecurityHelper;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * One More Like This search of a {@code SEARCH_INDEX_MORE} or {@code SEARCH_FIELDS_MORE} call, run once per statement and cached in
 * its context: the similar records by RID, each with the number of selected terms it holds.
 * <p>
 * The records are read by the plan, not by the search. A commit in between can delete a similar record and give its RID to another
 * one, or take the terms out of it: a record read once a commit overlapped the search is held to the terms the search selected, on
 * the record itself, and scored by those it holds (issue #16121, see {@link CommitOverlap}). A search no commit overlaps checks
 * nothing.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class MoreLikeThisFunctionSearch {
  private final CommitOverlap           overlap;
  private final MoreLikeThisRecordCheck check;
  private final Map<RID, Float>         scores   = new HashMap<>();
  private       float                   maxScore = 0f;

  /**
   * @param typeIndexes the index searched, or the members of a logical index. A record belongs to one type, so no two of them match
   *                    the same RID
   */
  MoreLikeThisFunctionSearch(final List<TypeIndex> typeIndexes, final Set<RID> sourceRids, final MoreLikeThisConfig config,
      final CommandContext context) {
    final DatabaseInternal database = (DatabaseInternal) context.getDatabase();
    // before the source records and the index are read: no commit published after it can be in what the search reads
    this.overlap = new CommitOverlap(database);
    this.check = new MoreLikeThisRecordCheck(database);

    for (final RID rid : sourceRids)
      if (!database.existsRecord(rid) || !SecurityHelper.isRecordReadable(database, rid))
        throw new RecordNotFoundException("Record " + rid + " not found", rid);

    // The terms are selected once per type index from the statistics of all its buckets (#14748), stopping when the statement is
    // terminated or past its deadline (#9894)
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    for (final TypeIndex typeIndex : typeIndexes)
      try (final IndexCursor cursor = FullTextSearch.searchMoreLikeThis(typeIndex, sourceRids, config, guard, check)) {
        while (cursor.hasNext()) {
          final RID rid = cursor.next().getIdentity();
          final float score = cursor.getScore();
          scores.put(rid, score);
          if (score > maxScore)
            maxScore = score;
        }
      }
  }

  /**
   * The condition evaluated on {@code currentRecord}: whether it is similar, with its score in {@code $score} and the score
   * normalized to 0.0-1.0 in {@code $similarity}, both 0 when it is not. Without a record, a cursor over every match, best first.
   */
  Object evaluate(final Identifiable currentRecord, final CommandContext context) {
    if (currentRecord == null)
      return allMatches();

    final Float found = scores.get(currentRecord.getIdentity());
    final float score = found == null ? 0f : currentScore(currentRecord, found);
    context.setVariable("$score", score);
    // a record that changed after the search can hold more of the terms than the best match had
    context.setVariable("$similarity", score > 0f ? Math.min(1f, score / maxScore) : 0f);
    return score > 0f;
  }

  /**
   * The score of a record whose RID the search matched: the one the search gave when no commit overlapped it, or when the record
   * cannot tell, and otherwise the terms the record holds now, 0 when it holds none or is gone.
   */
  private float currentScore(final Identifiable currentRecord, final float found) {
    // before the state is asked for: the plan can have fetched the record without its content
    final Record record = CommitOverlap.load(currentRecord);
    if (record == null)
      return 0f;
    if (overlap.isOneState())
      return found;
    final Document document = CommitOverlap.indexedValues(record);
    final int terms = document != null ? countTerms(document) : MoreLikeThisRecordCheck.UNKNOWN;
    return terms == MoreLikeThisRecordCheck.UNKNOWN ? found : terms;
  }

  /** One record at a time: the rows of a statement can be evaluated by more than one thread, and the check is not thread-safe. */
  private synchronized int countTerms(final Document document) {
    return check.countTerms(document);
  }

  private IndexCursor allMatches() {
    final List<IndexCursorEntry> entries = new ArrayList<>(scores.size());
    for (final Map.Entry<RID, Float> entry : scores.entrySet())
      entries.add(new IndexCursorEntry(new Object[] {}, entry.getKey(), entry.getValue().intValue()));
    entries.sort((a, b) -> Integer.compare(b.score, a.score));
    return new TempIndexCursor(entries);
  }
}
