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
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.MurmurHash;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.utility.RidLongHashMap;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * What a statement with a {@code CALL { } IN TRANSACTIONS} committed so far, one hash of the content per record: how a later batch
 * tells the content its own statement left in a record from the content another transaction committed there (issue #16084). The
 * statement's own writes never unselect a row it already matched, so {@link SelectionPredicates} are not evaluated again on what
 * the statement committed, and are on anything else: the record another transaction claimed between two batches is refused.
 * <p>
 * Every plan nested in the statement shares it through {@link #inherit}. Not thread-safe, like the context that holds it.
 */
public final class CommittedContent {
  private static final String CONTEXT_KEY = "$cypher.committedContent";

  private final RidLongHashMap hashes = new RidLongHashMap();

  /** The records a transaction is about to commit, with the content each was read with: {@link #committed} is called after the commit. */
  public static final class Pending {
    private final List<Document> records;
    private final Binary[]       contentRead;

    private Pending(final List<Document> records) {
      this.records = records;
      this.contentRead = new Binary[records.size()];
      for (int i = 0; i < contentRead.length; i++)
        contentRead[i] = ((BaseRecord) records.get(i)).getBuffer();
    }
  }

  private CommittedContent() {
  }

  /** What {@code tx} is about to commit, null when it wrote no property of a record that existed before. */
  public static Pending beforeCommit(final TransactionContext tx) {
    final List<Document> records = new ArrayList<>();
    tx.collectRecordsWithAssignedProperties(records);
    return records.isEmpty() ? null : new Pending(records);
  }

  /** Notes for the statement {@code context} runs that the transaction {@code pending} was taken from has committed. */
  public static void committed(final Pending pending, final CommandContext context) {
    if (pending == null)
      return;
    final CommittedContent content;
    if (context.getCachedValue(CONTEXT_KEY) instanceof CommittedContent existing)
      content = existing;
    else {
      content = new CommittedContent();
      context.setCachedValue(CONTEXT_KEY, content);
    }
    for (int i = 0; i < pending.contentRead.length; i++) {
      final Document record = pending.records.get(i);
      // The commit gives a record it writes the bytes it stored. One that kept its buffer was not written
      final Binary stored = ((BaseRecord) record).getBuffer();
      if (stored != null && stored != pending.contentRead[i])
        content.hashes.put(record.getIdentity(), hash(stored));
    }
  }

  /** Whether {@code content}, just loaded for the record {@code rid}, is what the statement of {@code context} committed there last. */
  public static boolean holds(final RID rid, final Binary content, final CommandContext context) {
    if (rid == null || content == null || !(context.getCachedValue(CONTEXT_KEY) instanceof CommittedContent committed)
        || !committed.hashes.containsKey(rid.getBucketId(), rid.getPosition()))
      return false;
    return committed.hashes.get(rid, 0L) == hash(content);
  }

  /** Makes the context of a nested plan answer with what the enclosing statement committed. */
  public static void inherit(final CommandContext inner, final CommandContext outer) {
    if (outer != null && outer.getCachedValue(CONTEXT_KEY) instanceof CommittedContent committed)
      inner.setCachedValue(CONTEXT_KEY, committed);
  }

  private static long hash(final Binary content) {
    final int from = content.getContentBeginOffset();
    final byte[] bytes = content.getContent();
    return MurmurHash.hash64(from == 0 ? bytes : Arrays.copyOfRange(bytes, from, from + content.size()), content.size());
  }
}
