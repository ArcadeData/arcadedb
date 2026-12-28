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
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.HashMap;
import java.util.Map;

/**
 * The content the records a running statement wrote had before it wrote them, which is what the rows it had matched already were
 * selected on (issue #16158). A write lines the later rows up with the written copy, so when {@link SelectionPredicates} evaluates the
 * predicates of such a row again, a predicate that also reads another record would be answered by the statement's own write of
 * that record, and refuse the row as if a concurrent commit had unselected it.
 * <p>
 * A copy taken for update keeps the content it was built from until the commit, so in a transaction that had written nothing
 * nothing is kept here. Only when the transaction had written before does that content differ from what the statement matched, and
 * then the content of each record is noted before the first write the statement makes to it. Nothing at all is done for a
 * statement none of whose predicates reads two records.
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

  // The content before the first write of the statement: the buffer of a record the transaction had assigned nothing to, else a
  // snapshot of what it had assigned. Null until the first note
  private Map<RID, Object> noted;
  private boolean          started;
  private boolean          notes;

  private MatchedContent() {
  }

  /** The instance of the statement {@code context} runs, created on first use. */
  static MatchedContent of(final CommandContext context) {
    if (context.getCachedValue(CONTEXT_KEY) instanceof MatchedContent existing)
      return existing;
    final MatchedContent created = new MatchedContent();
    context.setCachedValue(CONTEXT_KEY, created);
    return created;
  }

  /** Makes a nested plan that writes note in, and read from, the instance of the enclosing statement. */
  public static void inherit(final CommandContext inner, final CommandContext outer) {
    if (outer != null)
      inner.setCachedValue(CONTEXT_KEY, of(outer));
  }

  boolean isStarted() {
    return started;
  }

  /**
   * Called before the statement writes the first row that a predicate reading two records selected: from here on {@link #beforeWrite}
   * notes what the statement writes, if the transaction had written something already.
   */
  void start(final CommandContext context) {
    started = true;
    notes = context.getDatabase().getTransaction().hasWrittenRecords();
  }

  /** Called with the copy a clause is about to assign or remove a property of, before it does. */
  public void beforeWrite(final MutableDocument record) {
    if (!notes)
      return;
    final RID rid = record.getIdentity();
    // A lightweight relationship holds no content, and a record with no identity was matched by no row
    if (rid == null || rid.getPosition() < 0)
      return;
    if (noted == null)
      noted = new HashMap<>();
    else if (noted.containsKey(rid))
      return;
    final Binary read = record.getBuffer();
    noted.put(rid, read == null || record.arePropertiesAssigned() ? record.snapshot() : read);
  }

  /**
   * {@code record}, which a row binds, as it was before the statement wrote it, or {@code record} itself when the statement did not.
   * A vertex a label write of the statement moved to another type is answered as the one that was matched.
   */
  Document asMatched(final Document record, final CommandContext context) {
    final LabelReplacements replacements = LabelReplacements.existing(context);
    final Document moved = replacements != null ? replacements.originalOf(record) : null;
    final Document matched = moved != null ? moved : record;
    final RID rid = matched.getIdentity();
    if (rid == null || rid.getPosition() < 0)
      return matched;

    final Object before = noted != null ? noted.get(rid) : null;
    if (before instanceof Document snapshot)
      return snapshot;
    if (before instanceof Binary content)
      return withContent(matched, content);
    // With nothing noted for it, a copy assigned before the statement ran is as the statement matched it
    if (!notes && matched instanceof MutableDocument written && written.arePropertiesAssigned() && written.getBuffer() != null)
      return withContent(written, written.getBuffer());
    return matched;
  }

  /** Whether {@code record} holds what an earlier batch of the statement committed, so that what was matched is not known any more. */
  static boolean isCommittedByStatement(final Document record, final CommandContext context) {
    return record instanceof BaseRecord stored && CommittedContent.holds(record.getIdentity(), stored.getBuffer(), context);
  }

  private static Document withContent(final Document record, final Binary content) {
    final DatabaseInternal database = (DatabaseInternal) record.getDatabase();
    content.rewind();
    return (ImmutableDocument) database.getRecordFactory()
        .newImmutableRecord(database, record.getType(), record.getIdentity(), content, null);
  }
}
