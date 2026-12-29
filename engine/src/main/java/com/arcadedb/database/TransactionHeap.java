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
package com.arcadedb.database;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.utility.FileUtils;

import java.util.Collection;
import java.util.Map;

/**
 * The estimated heap one transaction holds until it ends - the pages it creates or takes a copy of to modify, the records it
 * writes and the index entries it queues - reserved from the budget the buffers of the queries share
 * ({@link GlobalConfiguration#QUERY_MAX_HEAP_RAM}).
 * <p>
 * A charge is an addition and a compare: the bytes reach the tracker, and its monitor, {@link #FORWARD_BYTES} at a time, and the
 * tracker reserves nothing for the first {@link QueryHeapTracker#UNRESERVED_BYTES}, so an ordinary transaction never touches the
 * shared counter. Only what is written while the transaction is open is counted ({@link TransactionContext} does not charge from the
 * moment the commit starts to write): what the commit adds is in proportion to it, and it is not refused.
 * <p>
 * The count errs on the high side: a record deleted again, or an index entry taken back, stays counted until the transaction, or the
 * statement that wrote it, is taken back.
 * <p>
 * Not thread-safe: a transaction belongs to one thread at a time.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class TransactionHeap {
  /** The bytes counted before they are handed to the tracker. */
  private static final int  FORWARD_BYTES     = 16 * 1024;
  /** A record without its content: the object, its RID, the buffers that wrap its bytes, its entry in the maps of the transaction. */
  private static final int  RECORD_BYTES      = 256;
  /** The table and the views of the map a document keeps its properties in. */
  private static final int  PROPERTIES_BYTES  = 128;
  /** What a property takes in its map beyond its serialized content: the entry, and the header of the value. */
  private static final int  PROPERTY_OVERHEAD = HeapEstimator.HASH_ENTRY_BYTES + HeapEstimator.OBJECT_BYTES;
  /** A queued index entry without its key values: the keys, and the entries of the maps that hold them. */
  private static final int  INDEX_ENTRY_BYTES = 200;
  /** Containers nested deeper than this are left to {@link HeapEstimator}. */
  private static final int  MAX_DEPTH         = 32;

  private QueryHeapTracker tracker;
  private boolean          budgeted;
  private long             held;
  private long             forwarded;

  /** Starts counting for the transaction that begins. */
  void begin() {
    release();
    budgeted = QueryHeapBudget.isEnabled();
  }

  QueryHeapTracker getTracker() {
    if (tracker == null)
      tracker = new QueryHeapTracker();
    return tracker;
  }

  boolean isBudgeted() {
    return budgeted;
  }

  long getHeldBytes() {
    return held;
  }

  /**
   * Accounts {@code bytes} more, or less when negative.
   *
   * @return null when they are granted, otherwise what the caller has to fail with: nothing is accounted then
   */
  RuntimeException charge(final long bytes) {
    final long previous = held;
    held = Math.max(0L, held + bytes);
    final long pending = held - forwarded;
    if (pending < FORWARD_BYTES) {
      if (pending <= -FORWARD_BYTES) {
        // Something was forwarded, so the tracker is there
        tracker.release(-pending);
        forwarded = held;
      }
      return null;
    }
    try {
      getTracker().charge(pending, "state of a transaction");
    } catch (final HeapLimitExceededException e) {
      held = previous;
      // The tracker words its refusal for the buffer of a query: no LIMIT makes a transaction hold less
      return new HeapLimitExceededException("The transaction is too large: the pages, records and index entries it keeps in heap until "
          + "its commit, with the buffers of its statement, would take more than the whole budget of "
          + FileUtils.getSizeAsString(QueryHeapBudget.getLimitBytes()) + ". Commit in smaller batches (in OpenCypher, CALL { ... } IN TRANSACTIONS) or set "
          + GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey() + " to increase the budget");
    } catch (final RuntimeException e) {
      held = previous;
      return e;
    }
    forwarded = held;
    return null;
  }

  /** Goes back to the {@code mark} {@link #getHeldBytes()} answered when a statement began: what it wrote is held no more. */
  void restore(final long mark) {
    // Less than at the mark when the statement made a record smaller, which is as large as it was again. What was given back is asked
    // for with the next charge: taking a statement back cannot be refused
    held = mark;
    if (forwarded > mark) {
      tracker.release(forwarded - mark);
      forwarded = mark;
    }
  }

  /** Gives everything back to the budget: the transaction is over. */
  void release() {
    if (forwarded > 0)
      tracker.close();
    held = 0L;
    forwarded = 0L;
  }

  /** Whether the transaction holds one part in {@code parts} of the budget: see {@link TransactionContext#isBatchLarge(int)}. */
  boolean holdsPartOfBudget(final int parts) {
    return budgeted && held > 0 && held >= QueryHeapBudget.getLimitBytes() / parts;
  }

  // ------------------------------------------------------------------------------------------------------------------------------
  // ESTIMATES
  // ------------------------------------------------------------------------------------------------------------------------------

  /** What {@code record} is accounted for already, when it is one whose content can grow after it was written. */
  static int chargedOf(final Record record) {
    return record instanceof MutableDocument document ? document.transactionHeap : 0;
  }

  static void setCharged(final Record record, final int bytes) {
    if (record instanceof MutableDocument document)
      document.transactionHeap = bytes;
  }

  /**
   * The estimated heap a written record takes until the transaction ends: its serialized content and, for a document, the property
   * values it holds next to it. For an update the commit writes ({@code deferred}) also the new content the commit serializes, and
   * the room it takes in the pages past the one the record has.
   */
  static int ofRecord(final Record record, final boolean deferred) {
    final Binary buffer = record instanceof BaseRecord base ? base.getBuffer() : null;
    final long stored = buffer != null ? buffer.size() : 0L;
    long bytes = RECORD_BYTES + stored;
    if (record instanceof MutableDocument document && document.map != null) {
      final long properties = ofProperties(document, 0);
      bytes += PROPERTIES_BYTES + properties;
      if (deferred) {
        final long content = Math.max(0L, properties - (long) PROPERTY_OVERHEAD * document.map.size());
        bytes += content + Math.max(0L, content - stored);
      }
    }
    return (int) Math.min(Integer.MAX_VALUE, bytes);
  }

  static long ofIndexEntry(final Object[] keys) {
    return INDEX_ENTRY_BYTES + ofValue(keys, 0);
  }

  private static long ofProperties(final MutableDocument document, final int depth) {
    long bytes = 0L;
    for (final Object value : document.map.values())
      bytes += HeapEstimator.HASH_ENTRY_BYTES + ofValue(value, depth + 1);
    return bytes;
  }

  /** As {@link HeapEstimator#estimate(Object)}, with a document counted as {@link #ofProperties} does wherever the value holds it. */
  private static long ofValue(final Object value, final int depth) {
    if (depth < MAX_DEPTH) {
      if (value instanceof MutableDocument document && document.map != null)
        // Written as a link when it is a record of its own, which is accounted where it is written
        return document.getIdentity() != null ? RECORD_BYTES : RECORD_BYTES + PROPERTIES_BYTES + ofProperties(document, depth);
      if (value instanceof Map<?, ?> map) {
        long bytes = PROPERTIES_BYTES;
        for (final Map.Entry<?, ?> entry : map.entrySet())
          bytes += HeapEstimator.HASH_ENTRY_BYTES + ofValue(entry.getKey(), depth + 1) + ofValue(entry.getValue(), depth + 1);
        return bytes;
      }
      if (value instanceof Collection<?> collection) {
        long bytes = HeapEstimator.HASH_ENTRY_BYTES;
        for (final Object element : collection)
          bytes += HeapEstimator.REFERENCE_BYTES + ofValue(element, depth + 1);
        return bytes;
      }
      if (value instanceof Object[] array) {
        long bytes = HeapEstimator.OBJECT_BYTES;
        for (final Object element : array)
          bytes += HeapEstimator.REFERENCE_BYTES + ofValue(element, depth + 1);
        return bytes;
      }
    }
    if (value instanceof Binary binary)
      return HeapEstimator.OBJECT_BYTES + binary.size();
    return HeapEstimator.estimate(value);
  }
}
