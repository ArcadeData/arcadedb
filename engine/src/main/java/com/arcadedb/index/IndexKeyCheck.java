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
import com.arcadedb.database.DocumentIndexer;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.schema.Schema;
import com.arcadedb.serializer.BinaryComparator;

import java.util.function.Consumer;

/**
 * Tells an index entry whose record is still the one it was written for from an entry that names the slot of another record (issue
 * #15998). A REPEATABLE_READ transaction can read the entry from an index page it pinned long ago and the record from a bucket page it
 * reads now: when the record was deleted meanwhile and its slot given to a new one, the entry answers a record of another key, and no
 * commit has to overlap the lookup for that.
 * <p>
 * The answer is {@code false} only when the record is certainly not indexed under the key. A key that cannot be checked on the record
 * (an index that does not key the property value, a value the comparator refuses) answers {@code true}: a row must not be lost because
 * it could not be checked.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class IndexKeyCheck {
  private static final BinaryComparator COMPARATOR = new BinaryComparator();

  private IndexKeyCheck() {
  }

  /**
   * @param key the key of the entry, or its leading columns: a value per property, as the index holds it or as the caller looked it up
   */
  public static boolean mayBeIndexedUnder(final DatabaseInternal database, final Index index, final Document record, final Object[] key) {
    if (!(index instanceof final IndexInternal internal) || key == null)
      return true;
    try {
      final Schema.INDEX_TYPE type = index.getType();
      if (type == null || !type.isExactKeyLookup())
        return true;

      final DocumentIndexer indexer = database.getIndexer();
      if (holds(indexer, internal, record, key))
        return true;

      // The index of the record's own bucket may spell its keys as an older build did
      final IndexInternal onBucket = indexOnBucketOf(internal, record);
      if (onBucket != internal && holds(indexer, onBucket, record, key))
        return true;

      // A record the transaction updated, or one a listener rewrote on read, is indexed under other values than the ones it answers
      final Document indexed = indexer.getIndexedStateIfDifferent(record);
      return indexed != null && holds(indexer, onBucket, indexed, key);
    } catch (final IndexException | IllegalArgumentException | UnsupportedOperationException | ClassCastException e) {
      return true;
    }
  }

  private static boolean holds(final DocumentIndexer indexer, final IndexInternal index, final Document record, final Object[] key) {
    final Matcher matcher = new Matcher(index, key);
    indexer.forEachIndexKey(index, record, matcher);
    return matcher.found;
  }

  private static IndexInternal indexOnBucketOf(final IndexInternal index, final Document record) {
    if (index instanceof final TypeIndex typeIndex && record.getIdentity() != null)
      for (final IndexInternal onBucket : typeIndex.getIndexesOnBuckets())
        if (onBucket.getAssociatedBucketId() == record.getIdentity().getBucketId())
          return onBucket;
    return index;
  }

  private static final class Matcher implements Consumer<Object[]> {
    private final IndexInternal index;
    private final Object[]      key;
    private final Object[]      convertedKey;
    private final byte[]        keyTypes;
    private       boolean       found;

    private Matcher(final IndexInternal index, final Object[] key) {
      this.index = index;
      this.key = key;
      this.convertedKey = index.convertLookupKeys(key);
      this.keyTypes = index.getBinaryKeyTypes();
    }

    @Override
    public void accept(final Object[] recordKeys) {
      if (found || recordKeys.length < key.length)
        return;
      final Object[] converted = index.convertWrittenKeys(recordKeys);
      if (matches(recordKeys, converted)) {
        found = true;
        return;
      }
      // an entry an older build wrote is under the text it spelled the value with
      final Object[] legacy = index instanceof final LSMTreeIndex lsmIndex ? lsmIndex.legacyKeys(recordKeys, converted) : null;
      found = legacy != null && matches(recordKeys, legacy);
    }

    private boolean matches(final Object[] recordKeys, final Object[] converted) {
      for (int i = 0; i < key.length; i++)
        if (!BinaryComparator.equals(convertedKey[i], converted[i]) && !BinaryComparator.equals(key[i], recordKeys[i])
            && !sameInIndexOrder(i, converted[i]))
          return false;
      return true;
    }

    /** Whether the comparator of the index, which has the last word on what is one key, puts the two values at one place. */
    private boolean sameInIndexOrder(final int i, final Object value) {
      return convertedKey[i] != null && value != null && COMPARATOR.compare(convertedKey[i], keyTypes[i], value, keyTypes[i]) == 0;
    }
  }
}
