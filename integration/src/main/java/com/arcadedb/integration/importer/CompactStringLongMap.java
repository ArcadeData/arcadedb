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
package com.arcadedb.integration.importer;

import java.util.Arrays;

/**
 * Open-addressing hash map from a {@link String} key to a primitive {@code long}, built for the id maps of the bulk
 * importers, where it holds one entry per imported node.
 * <p>
 * A {@code HashMap<String, Long>} spends about 120 bytes of objects on an entry before the characters of the key: the
 * {@code String}, its backing array, the map node and the boxed value. Here the characters of every key are copied into
 * large shared pages (one byte per character when the key is Latin-1, two otherwise, plus a 1-5 byte length prefix), and
 * each slot is three primitive array cells: a reference into the pages, the cached hash and the value. An entry costs
 * about 30 bytes plus the characters of its key, with no object per entry for the garbage collector to trace.
 * <p>
 * Looking up a key allocates nothing: it is compared character by character with the copy in the pages.
 * <p>
 * Not thread-safe.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class CompactStringLongMap {
  /** Returned when a key is not in the map. It cannot be stored as a value. */
  static final long MISSING = Long.MIN_VALUE;

  private static final int   PAGE_SIZE    = 1 << 20;
  private static final int   MAX_CAPACITY = 1 << 30;
  private static final float LOAD_FACTOR  = 0.7f;

  private byte[][] pages     = new byte[16][];
  private int      pageCount = 0;
  // FREE SPACE STARTS HERE IN THE LAST PAGE
  private int      pageOffset;

  // ((page << 32) | offset) + 1 OF THE KEY, 0 FOR AN EMPTY SLOT
  private long[] refs;
  private int[]  hashes;
  private long[] values;
  private int    mask;
  private int    size;
  private int    threshold;

  CompactStringLongMap(final int expected) {
    int capacity = 16;
    while (capacity < MAX_CAPACITY && capacity * LOAD_FACTOR < expected)
      capacity <<= 1;
    allocate(capacity);
  }

  int size() {
    return size;
  }

  /**
   * Answers the value of {@code key}, or {@link #MISSING} when the map does not hold it.
   */
  long get(final String key) {
    final int hash = hash(key);
    int i = hash & mask;
    long ref;
    while ((ref = refs[i]) != 0) {
      if (hashes[i] == hash && keyEquals(ref - 1, key))
        return values[i];
      i = (i + 1) & mask;
    }
    return MISSING;
  }

  /**
   * Stores {@code value} for {@code key} unless the map already holds the key.
   *
   * @return the value already held for {@code key}, or {@link #MISSING} when this call stored it
   */
  long putIfAbsent(final String key, final long value) {
    return insert(key, value, false);
  }

  /**
   * Stores {@code value} for {@code key}, replacing the value already held for it.
   *
   * @return the value held for {@code key} before, or {@link #MISSING} when the map did not hold it
   */
  long put(final String key, final long value) {
    return insert(key, value, true);
  }

  private long insert(final String key, final long value, final boolean replace) {
    if (value == MISSING)
      throw new IllegalArgumentException("Value cannot be Long.MIN_VALUE (reserved as the missing marker)");

    final int hash = hash(key);
    int i = hash & mask;
    long ref;
    while ((ref = refs[i]) != 0) {
      if (hashes[i] == hash && keyEquals(ref - 1, key)) {
        final long previous = values[i];
        if (replace)
          values[i] = value;
        return previous;
      }
      i = (i + 1) & mask;
    }

    // REFUSED BEFORE ANY SLOT IS WRITTEN: A KEY STORED AND THEN REFUSED WOULD STILL BE FOUND BY get()
    if (size + 1 >= threshold && refs.length == MAX_CAPACITY)
      throw new ImportException("Too many keys in the id map: the limit is " + (threshold - 1));

    refs[i] = storeKey(key) + 1;
    hashes[i] = hash;
    values[i] = value;
    if (++size >= threshold)
      resize();
    return MISSING;
  }

  private static int hash(final String key) {
    // MURMUR3 FINALIZER OVER THE (CACHED) STRING HASH: LINEAR PROBING NEEDS THE LOW BITS WELL MIXED
    int h = key.hashCode();
    h ^= h >>> 16;
    h *= 0x85ebca6b;
    h ^= h >>> 13;
    h *= 0xc2b2ae35;
    h ^= h >>> 16;
    return h;
  }

  private long storeKey(final String key) {
    final int length = key.length();
    boolean wide = false;
    for (int i = 0; i < length; i++)
      if (key.charAt(i) > 0xFF) {
        wide = true;
        break;
      }

    final long header = ((long) length << 1) | (wide ? 1 : 0);
    final int needed = varLongSize(header) + (wide ? length * 2 : length);

    final byte[] page;
    if (needed > PAGE_SIZE) {
      // A KEY LARGER THAN A PAGE GETS A PAGE OF ITS OWN, LEFT FULL SO THE NEXT KEY OPENS A NEW ONE
      page = newPage(needed);
      pageOffset = needed;
    } else if (pageCount == 0 || pageOffset + needed > pages[pageCount - 1].length) {
      page = newPage(PAGE_SIZE);
      pageOffset = needed;
    } else {
      page = pages[pageCount - 1];
      pageOffset += needed;
    }

    final int start = pageOffset - needed;
    int pos = writeVarLong(page, start, header);
    if (wide)
      for (int i = 0; i < length; i++) {
        final char c = key.charAt(i);
        page[pos++] = (byte) (c >>> 8);
        page[pos++] = (byte) c;
      }
    else
      for (int i = 0; i < length; i++)
        page[pos++] = (byte) key.charAt(i);

    return ((long) (pageCount - 1) << 32) | start;
  }

  private byte[] newPage(final int pageSize) {
    if (pageCount == pages.length)
      pages = Arrays.copyOf(pages, pages.length * 2);
    final byte[] page = new byte[pageSize];
    pages[pageCount++] = page;
    return page;
  }

  private boolean keyEquals(final long ref, final String key) {
    final byte[] page = pages[(int) (ref >>> 32)];
    int pos = (int) ref;

    // INLINED VARLONG READ OF THE HEADER
    long header = 0;
    int shift = 0;
    byte b;
    do {
      b = page[pos++];
      header |= (long) (b & 0x7F) << shift;
      shift += 7;
    } while (b < 0);

    final int length = (int) (header >>> 1);
    if (length != key.length())
      return false;

    if ((header & 1) != 0) {
      for (int i = 0; i < length; i++, pos += 2)
        if (key.charAt(i) != (char) (((page[pos] & 0xFF) << 8) | (page[pos + 1] & 0xFF)))
          return false;
    } else {
      for (int i = 0; i < length; i++)
        if (key.charAt(i) != (char) (page[pos++] & 0xFF))
          return false;
    }
    return true;
  }

  private static int varLongSize(long value) {
    int size = 1;
    while ((value >>>= 7) != 0)
      ++size;
    return size;
  }

  private static int writeVarLong(final byte[] page, int pos, long value) {
    while ((value & ~0x7FL) != 0) {
      page[pos++] = (byte) ((value & 0x7F) | 0x80);
      value >>>= 7;
    }
    page[pos++] = (byte) value;
    return pos;
  }

  private void allocate(final int capacity) {
    refs = new long[capacity];
    hashes = new int[capacity];
    values = new long[capacity];
    mask = capacity - 1;
    threshold = (int) (capacity * LOAD_FACTOR);
  }

  // NEVER CALLED AT MAX_CAPACITY: insert() REFUSES THE KEY THAT WOULD REACH THE THRESHOLD THERE
  private void resize() {
    final long[] oldRefs = refs;
    final int[] oldHashes = hashes;
    final long[] oldValues = values;
    allocate(oldRefs.length << 1);

    // THE CACHED HASHES RE-PLACE EVERY ENTRY WITHOUT READING A KEY BACK FROM THE PAGES
    for (int i = 0; i < oldRefs.length; i++)
      if (oldRefs[i] != 0) {
        int j = oldHashes[i] & mask;
        while (refs[j] != 0)
          j = (j + 1) & mask;
        refs[j] = oldRefs[i];
        hashes[j] = oldHashes[i];
        values[j] = oldValues[i];
      }
  }
}
