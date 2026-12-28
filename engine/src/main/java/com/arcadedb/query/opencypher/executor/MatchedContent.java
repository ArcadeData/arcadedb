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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.database.BaseRecord;
import com.arcadedb.database.Binary;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.schema.DocumentType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

/**
 * The content the records a running statement wrote had before it wrote them (issue #16158). A write lines the later rows up with the
 * written copy, so when {@link SelectionPredicates} evaluates the predicates of such a row again, a predicate that also reads another
 * record would be answered by the statement's own write of that record, and refuse the row as if a concurrent commit had
 * unselected it.
 * <p>
 * A row was matched on the writes of the clauses before its MATCH, and not on those of the clauses after it: a record is noted before
 * the first write of the clauses after each MATCH whose predicates read two records, and answered as of the MATCH that is asked
 * for. A note is the content the copy was read with while the transaction had assigned nothing to it, which costs a reference, and a
 * snapshot otherwise. Nothing is noted for a statement none of whose predicates reads two records of a row, and what was noted goes
 * when a batch of a {@code CALL { } IN TRANSACTIONS} ends: a record no note answers for is read as it is now.
 * <p>
 * Only the records a row binds are answered: a predicate that reaches a record through the graph ({@code EXISTS { }},
 * {@code endNode(r)}) reads it as the transaction left it.
 * <p>
 * Every plan nested in the statement shares it through {@link #inherit}. Not thread-safe, like the context that holds it.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class MatchedContent {
  private static final String CONTEXT_KEY = "$cypher.matchedContent";

  /**
   * One content of a record: what it held before {@code writer} wrote it.
   *
   * @param time    how many notes were taken before this one
   * @param content the buffer the record was read with, or the record itself when no later write reaches it
   */
  private record Note(long time, SelectionPredicates writer, DocumentType type, RID rid, Object content) {
  }

  // By record, in the order they were taken. A vertex a label write moved shares the notes of the one it replaced
  private final Map<RID, List<Note>>                 notes = new HashMap<>();
  // When the current run of each body began: a body runs again for every outer row, and matches what its earlier runs wrote
  private final IdentityHashMap<List<ClauseEntry>, Long> runs = new IdentityHashMap<>();
  private       long                                 time;
  private       boolean                              started;

  private MatchedContent() {
  }

  /** The instance of the statement {@code context} runs, created on first use. */
  public static MatchedContent of(final CommandContext context) {
    if (context.getCachedValue(CONTEXT_KEY) instanceof MatchedContent existing)
      return existing;
    final MatchedContent created = new MatchedContent();
    context.setCachedValue(CONTEXT_KEY, created);
    return created;
  }

  /** Makes a nested plan that writes note in, and read from, the instance of the enclosing statement. */
  public static void inherit(final CommandContext inner, final CommandContext outer) {
    inner.setCachedValue(CONTEXT_KEY, of(outer));
  }

  /** Called when the body whose clauses are {@code clauses} starts to run for an outer row. */
  public void bodyRuns(final List<ClauseEntry> clauses) {
    if (clauses != null)
      runs.put(clauses, time);
  }

  /** Called when the transaction of a batch ended: what its records held before is not kept for the batches after it. */
  public static void batchEnded(final CommandContext context) {
    if (context.getCachedValue(CONTEXT_KEY) instanceof MatchedContent content)
      content.notes.clear();
  }

  boolean isStarted() {
    return started;
  }

  /** Called before the statement writes the first row that a predicate reading two records selected: nothing is noted until then. */
  void start() {
    started = true;
  }

  /**
   * Called with the copy a clause is about to change, or the vertex it is about to move to another type, before it does.
   *
   * @param writer the predicates in force at the clause
   */
  public void beforeWrite(final Document record, final SelectionPredicates writer) {
    if (!started)
      return;
    final RID rid = record.getIdentity();
    // A lightweight relationship holds no content, and a record with no identity was matched by no row
    if (rid == null || rid.getPosition() < 0)
      return;
    final List<Note> taken = notes.get(rid);
    if (!writer.needsNote(this, rid))
      return;
    final Object content;
    if (!(record instanceof MutableDocument copy))
      content = record;
    else {
      final Binary read = ((BaseRecord) copy).getBuffer();
      content = read == null || copy.arePropertiesAssigned() ? copy.snapshot() : read;
    }
    final Note note = new Note(time++, writer, record.getType(), rid, content);
    if (taken != null)
      taken.add(note);
    else {
      final List<Note> first = new ArrayList<>(1);
      first.add(note);
      notes.put(rid, first);
    }
  }

  /** Called when a label write gave the vertex {@code from} the new identity {@code to}. */
  public void moved(final RID from, final RID to) {
    final List<Note> taken = notes.get(from);
    if (taken != null)
      notes.put(to, taken);
  }

  /** Whether the current run of the statement or body whose clauses are {@code clauses} is known. */
  boolean knowsRun(final List<ClauseEntry> clauses, final boolean body) {
    return !body || runs.containsKey(clauses);
  }

  /** Whether {@link #asMatched} answers from a note for {@code rid}. */
  boolean isNoted(final RID rid, final List<ClauseEntry> clauses, final int position) {
    return noteOf(rid, clauses, position) != null;
  }

  /**
   * {@code record}, which a row binds, as the clause at {@code position} of {@code clauses} matched it: as it was before the first
   * write of the clauses after that one in the current run, or {@code record} itself when none is noted.
   */
  Document asMatched(final Document record, final List<ClauseEntry> clauses, final int position) {
    final RID rid = record.getIdentity();
    final Note note = rid != null ? noteOf(rid, clauses, position) : null;
    if (note == null)
      return record;
    if (note.content() instanceof Document kept)
      return kept;
    final DatabaseInternal database = (DatabaseInternal) record.getDatabase();
    final Binary content = (Binary) note.content();
    content.rewind();
    return (Document) database.getRecordFactory().newImmutableRecord(database, note.type(), note.rid(), content, null);
  }

  private Note noteOf(final RID rid, final List<ClauseEntry> clauses, final int position) {
    final List<Note> taken = notes.get(rid);
    if (taken == null)
      return null;
    final Long began = runs.get(clauses);
    for (int i = 0; i < taken.size(); i++) {
      final Note note = taken.get(i);
      if ((began == null || note.time() >= began) && note.writer().writesAfter(clauses, position))
        return note;
    }
    return null;
  }
}
