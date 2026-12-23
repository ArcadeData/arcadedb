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

import com.arcadedb.database.Database;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.serializer.BinaryComparator;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.Function;

/**
 * The entries of an index range, all read before the first one is served. A statement that writes a column of the index it walks
 * moves entries inside the range: one moved ahead of a live cursor is met again, without end when the key keeps growing, and one
 * moved behind it before it was reached is never met (issues #10251, #15815). Read first, the range is the one the walk started from.
 * <p>
 * Only the addresses are held, an int and a long per entry, charged to the heap budget all queries share until the cursor is
 * drained or closed. They are not capped in number, since reading them first is what makes the write correct. A record deleted since
 * the range was read is still served, for the caller to skip when it loads it.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class ReadFirstIndexCursor implements IndexCursor {
  private static final int MAX_ENTRIES   = Integer.MAX_VALUE - 8;
  private static final int ENTRY_BYTES   = Integer.BYTES + Long.BYTES;
  private static final int FIRST_ENTRIES = 64;

  private final Database           database;
  private final OperationHeapLimit heapLimit;
  private       int[]              buckets;
  private       long[]             positions;
  private       int                entries;
  private       int                nextEntry;
  private       Identifiable       current;

  private ReadFirstIndexCursor(final CommandContext context, final String operation) {
    this.database = context.getDatabase();
    this.heapLimit = OperationHeapLimit.of(context, "record addresses", operation);
  }

  /**
   * Reads {@code source} to its end, bounded by the command deadline, and closes it, whether the read succeeds or not.
   *
   * @param operation what holds the addresses, as the heap budget's error message names it
   */
  public static IndexCursor of(final CommandContext context, final String operation, final IndexCursor source) {
    final ReadFirstIndexCursor cursor = new ReadFirstIndexCursor(context, operation);
    try (source) {
      cursor.allocate();
      cursor.readAll(source, WorkGuard.forCommandDeadline(context));
    } catch (final RuntimeException | Error e) {
      // THE CALLER HOLDS NO CURSOR TO CLOSE YET
      cursor.close();
      throw e;
    }
    return cursor;
  }

  /**
   * Reads the entries of every key of {@code keys}, one key after the other, into one cursor that serves them in that order: a seek of
   * several keys (issue #15858). The cursor of a key is opened by {@code open} once the one before it is closed. An entry two keys
   * reach is served twice.
   */
  public static <K> IndexCursor ofEach(final CommandContext context, final String operation, final List<K> keys,
      final Function<K, IndexCursor> open) {
    final ReadFirstIndexCursor cursor = new ReadFirstIndexCursor(context, operation);
    try {
      final WorkGuard guard = WorkGuard.forCommandDeadline(context);
      cursor.allocate();
      for (final K key : keys) {
        guard.check();
        try (final IndexCursor source = open.apply(key)) {
          cursor.readAll(source, guard);
        }
      }
      // A caller holds one of these per type it seeks: the budget must see each, however small
      cursor.heapLimit.settle();
    } catch (final RuntimeException | Error e) {
      // THE CALLER HOLDS NO CURSOR TO CLOSE YET
      cursor.close();
      throw e;
    }
    return cursor;
  }

  private void allocate() {
    heapLimit.charge((long) FIRST_ENTRIES * ENTRY_BYTES);
    buckets = new int[FIRST_ENTRIES];
    positions = new long[FIRST_ENTRIES];
  }

  private void readAll(final IndexCursor source, final WorkGuard guard) {
    while (source.hasNext()) {
      guard.checkPeriodically(entries);
      final Identifiable entry = source.next();
      // a range answers null at its tail when the keys left are all deleted
      if (entry == null)
        continue;
      if (entries == buckets.length)
        grow();
      final RID rid = entry.getIdentity();
      buckets[entries] = rid.getBucketId();
      positions[entries] = rid.getPosition();
      ++entries;
    }
  }

  private void grow() {
    if (entries == MAX_ENTRIES)
      throw new CommandExecutionException("An index range holds more than " + MAX_ENTRIES
          + " entries, more than a statement that writes its key can read first: narrow the range");
    final int capacity = (int) Math.min(MAX_ENTRIES, (long) entries << 1);
    heapLimit.charge((long) (capacity - entries) * ENTRY_BYTES);
    buckets = Arrays.copyOf(buckets, capacity);
    positions = Arrays.copyOf(positions, capacity);
  }

  @Override
  public boolean hasNext() {
    return nextEntry < entries;
  }

  @Override
  public Identifiable next() {
    if (nextEntry >= entries)
      throw new NoSuchElementException();
    current = database.newRID(buckets[nextEntry], positions[nextEntry]);
    ++nextEntry;
    return current;
  }

  @Override
  public Identifiable getRecord() {
    return current;
  }

  /** Not kept: the walks that read first ask for the records alone. */
  @Override
  public Object[] getKeys() {
    return null;
  }

  @Override
  public BinaryComparator getComparator() {
    return null;
  }

  @Override
  public byte[] getBinaryKeyTypes() {
    return new byte[0];
  }

  @Override
  public long estimateSize() {
    return entries;
  }

  @Override
  public Iterator<Identifiable> iterator() {
    return this;
  }

  /** Gives the heap back. Safe to call twice. */
  @Override
  public void close() {
    buckets = null;
    positions = null;
    entries = 0;
    nextEntry = 0;
    heapLimit.release();
  }
}
