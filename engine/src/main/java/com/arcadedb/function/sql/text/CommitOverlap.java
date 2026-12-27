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
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.RecordNotFoundException;

/**
 * Tells whether the records a full-text search names by RID, read after the search, are of the committed state the search read the
 * index in (issues #16074 and #16121). The matches of a search are RIDs, and a record is read when its row is asked for: in between,
 * a commit can delete a match and give its RID to a new record, or change the values of a match. The signal is the one the fetch of
 * an index uses before it checks a record against its key: the publication sequence of the page manager, taken before the index is
 * read, and whether a REPEATABLE_READ transaction held pages then (it can read the index from a page it pinned long before and the
 * record from a page it reads now, issue #15998).
 * <p>
 * With no commit since, the cost of a row is one read of the sequence.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CommitOverlap {
  private final   DatabaseInternal database;
  private final   long             sequence;
  private volatile boolean         overlapped;

  /** To be created BEFORE the search reads the index, and the records it takes its terms from. */
  CommitOverlap(final DatabaseInternal database) {
    this.database = database;
    this.sequence = database.getPageManager().getPublicationSequence();
    final TransactionContext tx = database.getTransactionIfExists();
    // an odd sequence is a publication under way: what the search reads can be of either state
    this.overlapped = (sequence & 1) != 0 || tx != null && tx.isRepeatableRead() && tx.holdsPages();
  }

  /** Whether the records read until now are of the state the index was read in. To be asked AFTER the record is read. */
  final boolean isOneState() {
    if (!overlapped && database.getPageManager().getPublicationSequence() != sequence)
      overlapped = true;
    return !overlapped;
  }

  /**
   * The record with its content read, or null when it is gone since the plan fetched it, or not to be read. The fetch of a list of
   * RIDs hands out, under READ_COMMITTED, records that read their content on the first access: to be called BEFORE
   * {@link #isOneState()}, so that the content is of the state that answers for.
   */
  static Record load(final Identifiable currentRecord) {
    try {
      final Record record = currentRecord instanceof final Record loaded ? loaded : currentRecord.getRecord(true);
      if (record instanceof final ImmutableDocument document && !document.loadContent())
        // an after-read listener filtered it away, which a fetch that loads its records answers as a record that is not there
        return null;
      return record;
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  /**
   * The record as the document whose values the index holds postings for, or null when they may not be: a document changed in memory
   * and not saved yet, or no document.
   */
  static Document indexedValues(final Record record) {
    return record instanceof final Document document && !(document instanceof final MutableDocument mutable && mutable.isDirty()) ?
        document :
        null;
  }
}
