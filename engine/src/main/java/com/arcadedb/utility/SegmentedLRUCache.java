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
package com.arcadedb.utility;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.ToIntFunction;

/**
 * Scan-resistant LRU cache (segmented LRU). A new entry enters a probationary segment and is promoted to the protected segment
 * only when it is hit again, so a burst of one-off keys (for example thousands of queries that embed their values in the text)
 * evicts other one-off keys instead of the entries the application keeps coming back to. The protected segment holds up to
 * {@value #PROTECTED_PERCENT}% of the capacity; a promotion that overflows it demotes its least recently used entry back to
 * probation. An entry needs a second hit to be protected, so one hit twice within a burst of more than the probation window (about
 * 20% of the capacity) of other new keys is still evicted. A capacity of 0 caches nothing. Null values are not cached (a null answer
 * means a miss). Not thread safe: wrap access in a synchronized block.
 * <p>
 * The entries can be bounded by their total weight too, read off the key when an entry comes in, moves between the segments or
 * leaves, never on a hit of a protected entry. The weight is split like the capacity: an entry heavier than the share of the
 * protected segment stays in probation, and one that does not fit next to the protected entries is not cached and evicts nothing.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class SegmentedLRUCache<K, V> {
  private static final int PROTECTED_PERCENT = 80;

  private int                       capacity;
  private int                       protectedCapacity;
  private final ToIntFunction<K>    weigher;
  private final long                maxWeight;
  private final long                protectedMaxWeight;
  private long                      probationWeight;
  private long                      protectedWeight;
  private final LinkedHashMap<K, V> probation;
  private final LinkedHashMap<K, V> protectedSegment;

  /** A cache bounded by its number of entries only. */
  public SegmentedLRUCache(final int capacity) {
    this(capacity, Long.MAX_VALUE, key -> 0);
  }

  /**
   * @param capacity  the most entries to hold
   * @param maxWeight the most the weights of the entries add up to
   * @param weigher   the weight of an entry by its key: not negative, and always the same for equal keys
   */
  public SegmentedLRUCache(final int capacity, final long maxWeight, final ToIntFunction<K> weigher) {
    this.weigher = weigher;
    this.maxWeight = Math.max(0, maxWeight);
    this.protectedMaxWeight = this.maxWeight / 100 * PROTECTED_PERCENT + this.maxWeight % 100 * PROTECTED_PERCENT / 100;
    setCapacity(capacity);
    this.probation = new LinkedHashMap<>(Math.max(16, (int) ((this.capacity - protectedCapacity) / 0.75) + 1), 0.75f, true);
    this.protectedSegment = new LinkedHashMap<>(Math.max(16, (int) (protectedCapacity / 0.75) + 1), 0.75f, true);
  }

  /** Returns the value for the key, or null. A hit refreshes the entry and promotes it out of probation. */
  public V get(final K key) {
    final V value = protectedSegment.get(key);
    if (value != null)
      return value;

    final int weight = weigher.applyAsInt(key);
    if (protectedCapacity == 0 || weight > protectedMaxWeight)
      return probation.get(key);

    final V probationary = probation.remove(key);
    if (probationary == null)
      return null;

    protectedSegment.put(key, probationary);
    probationWeight -= weight;
    protectedWeight += weight;
    // ends before the entry just promoted, the last one: alone it fits
    while (protectedSegment.size() > protectedCapacity || protectedWeight > protectedMaxWeight) {
      final Iterator<Map.Entry<K, V>> eldest = protectedSegment.entrySet().iterator();
      final Map.Entry<K, V> demoted = eldest.next();
      final int demotedWeight = weigher.applyAsInt(demoted.getKey());
      probation.put(demoted.getKey(), demoted.getValue());
      eldest.remove();
      protectedWeight -= demotedWeight;
      probationWeight += demotedWeight;
    }
    return probationary;
  }

  public void put(final K key, final V value) {
    if (capacity == 0)
      return;

    // an entry replaced weighs the same: nothing has to leave
    if (protectedSegment.containsKey(key)) {
      protectedSegment.put(key, value);
      return;
    }
    if (probation.containsKey(key)) {
      probation.put(key, value);
      return;
    }

    final int weight = weigher.applyAsInt(key);
    if (weight > maxWeight - protectedWeight)
      return;
    probation.put(key, value);
    probationWeight += weight;

    // The protected segment never holds the whole capacity, so the eldest is always one of probation, and never the new entry
    while (size() > capacity || probationWeight + protectedWeight > maxWeight) {
      final Iterator<K> eldest = probation.keySet().iterator();
      probationWeight -= weigher.applyAsInt(eldest.next());
      eldest.remove();
    }
  }

  public boolean containsKey(final K key) {
    return protectedSegment.containsKey(key) || probation.containsKey(key);
  }

  public V remove(final K key) {
    V value = protectedSegment.remove(key);
    if (value != null)
      protectedWeight -= weigher.applyAsInt(key);
    else {
      value = probation.remove(key);
      if (value != null)
        probationWeight -= weigher.applyAsInt(key);
    }
    return value;
  }

  public int size() {
    return probation.size() + protectedSegment.size();
  }

  /** What the weights of the entries add up to, 0 for a cache bounded by its number of entries only. */
  public long weight() {
    return probationWeight + protectedWeight;
  }

  public void clear() {
    probation.clear();
    protectedSegment.clear();
    probationWeight = 0;
    protectedWeight = 0;
  }

  /**
   * Empties the cache and bounds it to {@code capacity} from now on (issue #10155): the capacity is a database setting that can
   * change while the database is open. Not thread safe, like the rest of this class: call it under the lock the other accesses
   * take.
   */
  public void resize(final int capacity) {
    clear();
    setCapacity(capacity);
  }

  private void setCapacity(final int capacity) {
    this.capacity = Math.max(0, capacity);
    // a single slot cannot be split into two segments: it stays a plain probation slot
    this.protectedCapacity = this.capacity < 2 ? 0 : Math.max(1, this.capacity * PROTECTED_PERCENT / 100);
  }
}
