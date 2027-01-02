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
package com.arcadedb.query.opencypher.paths;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseStats;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.bucketselectionstrategy.BucketSelectionStrategy;
import com.arcadedb.database.bucketselectionstrategy.RoundRobinBucketSelectionStrategy;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.VirtualElement;
import com.arcadedb.query.opencypher.ast.OneHopPattern;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.utility.IntIntHashMap;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * What a comparison moves in a database although it is rolled back, put back when the comparison ends (#15799): the counters of the
 * database, which tests read to count the records a statement loads, and the bucket the next record of a type goes to, which decides its
 * record ID. What other threads counted in between is lost with it.
 * <p>
 * For a statement that writes, also where each bucket puts its next record: a page the comparison created is given up with the rollback,
 * and its number with it, so that the records of the test would get other record IDs. Not where another thread holds or committed a page
 * of the bucket: its numbers are taken.
 * <p>
 * A property name the database did not have stays: the dictionary commits it on its own, for the comparison as for the statement of the
 * test that runs next. The commit is counted as made by that statement.
 */
final class Footprint implements AutoCloseable {
  private static final Field STATS          = field(LocalDatabase.class, "stats");
  private static final Field CURRENT_BUCKET = field(RoundRobinBucketSelectionStrategy.class, "current");

  /** The counters of the engine that tests read, or that give a virtual node its ID, which a message or a row may show. */
  private static final Field[] ENGINE_COUNTERS = { field(VirtualElement.class, "NEXT_ID"),
      field(IncomingEdgeLookup.class, "SCANS_TAKEN"), field(IncomingEdgeLookup.class, "FALLBACK_SCANS") };
  private static final Field   ROWS_ANSWERED   = field(OneHopPattern.class, "ROWS_ANSWERED");

  private final Map<AtomicLong, Long>                counters = new IdentityHashMap<>();
  private final Map<BucketSelectionStrategy, Object> buckets  = new IdentityHashMap<>();

  private final LocalDatabase                        local;
  private final DatabaseStats                        stats;
  private final int                                  names;
  private final LongAdder                            rowsAnswered;
  private final long                                 rowsAnsweredBefore;

  private final List<Allocation>                     allocations = new ArrayList<>();

  Footprint(final DatabaseInternal database, final boolean writes) {
    local = (LocalDatabase) database.getEmbedded();
    names = names();
    try {
      stats = (DatabaseStats) STATS.get(local);
      for (final Field field : DatabaseStats.class.getFields())
        if (!Modifier.isStatic(field.getModifiers()) && field.getType() == AtomicLong.class) {
          final AtomicLong counter = (AtomicLong) field.get(stats);
          counters.put(counter, counter.get());
        }
      for (final Field field : ENGINE_COUNTERS) {
        final AtomicLong counter = (AtomicLong) field.get(null);
        counters.put(counter, counter.get());
      }
      rowsAnswered = (LongAdder) ROWS_ANSWERED.get(null);
      rowsAnsweredBefore = rowsAnswered.sum();
      for (final DocumentType type : local.getSchema().getTypes())
        if (type.getBucketSelectionStrategy() instanceof RoundRobinBucketSelectionStrategy strategy)
          buckets.put(strategy, CURRENT_BUCKET.get(strategy));
      if (writes)
        for (final Bucket bucket : local.getSchema().getBuckets())
          allocations.add(new Allocation((LocalBucket) bucket));
    } catch (final IllegalAccessException e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  public void close() {
    counters.forEach(AtomicLong::set);
    rowsAnswered.add(rowsAnsweredBefore - rowsAnswered.sum());
    stats.writeTx.addAndGet(names() - names);
    buckets.forEach((strategy, current) -> {
      try {
        CURRENT_BUCKET.set(strategy, current);
      } catch (final IllegalAccessException e) {
        throw new IllegalStateException(e);
      }
    });
    try {
      for (final Allocation allocation : allocations)
        allocation.restore();
    } catch (final IllegalAccessException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Where a bucket would put its next record: the number of its next page, and what it knows of the room in the pages it has. */
  private static final class Allocation {
    private static final Field   PAGES        = field(PaginatedComponent.class, "pageCount");
    private static final Field   NEXT_PAGE    = field(PaginatedComponent.class, "reservedPageCounter");
    private static final Field   ROOM         = field(LocalBucket.class, "freeSpaceInPages");
    private static final Field   TO_MEASURE   = field(LocalBucket.class, "pagesToRelist");
    private static final Field[] TAKEN        = { field(LocalBucket.class, "inFlightNewPages"), field(LocalBucket.class, "insertReservations") };
    private static final Field[] VALUES       = { field(LocalBucket.class, "timeOfLastStats"), field(LocalBucket.class, "gatherResumePage"),
        field(LocalBucket.class, "gatherTruncated"), field(LocalBucket.class, "gatherPagesLeftInLap"),
        field(LocalBucket.class, "unlistedRoomFrom") };
    private static final Field[] COUNTERS     = { field(LocalBucket.class, "changesFromLastStats"), field(LocalBucket.class, "gatherScans"),
        field(LocalBucket.class, "gatherPagesRead"), field(LocalBucket.class, "insertSlotsRead") };

    private final LocalBucket           bucket;
    private final int                   pages;
    private final int                   nextPage;
    private final Map<Integer, Integer> room     = new HashMap<>();
    private final Set<Integer>          toMeasure;
    private final Object[]              values   = new Object[VALUES.length];
    private final long[]                counters = new long[COUNTERS.length];

    private Allocation(final LocalBucket bucket) throws IllegalAccessException {
      this.bucket = bucket;
      pages = ((AtomicInteger) PAGES.get(bucket)).get();
      nextPage = ((AtomicInteger) NEXT_PAGE.get(bucket)).get();
      final IntIntHashMap map = (IntIntHashMap) ROOM.get(bucket);
      synchronized (map) {
        map.forEach(room::put);
        toMeasure = Set.copyOf(toMeasure());
        for (int i = 0; i < VALUES.length; i++)
          values[i] = VALUES[i].get(bucket);
        for (int i = 0; i < COUNTERS.length; i++)
          counters[i] = ((AtomicLong) COUNTERS[i].get(bucket)).get();
      }
    }

    private void restore() throws IllegalAccessException {
      final AtomicInteger next = (AtomicInteger) NEXT_PAGE.get(bucket);
      final int reached = next.get();
      for (final Field taken : TAKEN)
        if (!((Map<?, ?>) taken.get(bucket)).isEmpty())
          return;
      if (((AtomicInteger) PAGES.get(bucket)).get() != pages || !next.compareAndSet(reached, nextPage))
        return;
      final IntIntHashMap map = (IntIntHashMap) ROOM.get(bucket);
      synchronized (map) {
        map.clear();
        room.forEach(map::put);
        toMeasure().clear();
        toMeasure().addAll(toMeasure);
        for (int i = 0; i < VALUES.length; i++)
          VALUES[i].set(bucket, values[i]);
        for (int i = 0; i < COUNTERS.length; i++)
          ((AtomicLong) COUNTERS[i].get(bucket)).set(counters[i]);
      }
    }

    @SuppressWarnings("unchecked")
    private Set<Integer> toMeasure() throws IllegalAccessException {
      return (Set<Integer>) TO_MEASURE.get(bucket);
    }
  }

  private int names() {
    return local.getSchema().getDictionary().getDictionaryMap().size();
  }

  private static Field field(final Class<?> owner, final String name) {
    try {
      final Field field = owner.getDeclaredField(name);
      field.setAccessible(true);
      return field;
    } catch (final NoSuchFieldException e) {
      throw new IllegalStateException(e);
    }
  }
}
