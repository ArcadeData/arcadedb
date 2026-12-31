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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.RID;

import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.Set;

/**
 * Bitmap-based {@link Set} of RIDs: a bit per position, in pages of {@value #PAGE_BITS} positions allocated when the first RID of a page
 * is added ({@code content[bucket][page][word]}). Memory follows the pages that hold a RID, not the highest position of a bucket: dense
 * RIDs take about a bit each, scattered ones up to a page each, plus a directory entry per page up to the highest one. A set of many
 * widely scattered RIDs is still smaller in a {@link com.arcadedb.utility.RidHashSet}.
 * <p>
 * Iteration produces freshly allocated {@link RID} instances because the structure itself does not keep them.
 *
 * @author Luigi Dell'Aquila
 */
public class RidSet implements Set<RID> {

  private static final int  PAGE_SHIFT        = 12;
  private static final int  PAGE_BITS         = 1 << PAGE_SHIFT;
  static final         int  PAGE_WORDS        = PAGE_BITS / Long.SIZE;
  private static final int  INITIAL_DIRECTORY = 8;
  // The highest page a directory can reach: past any position a bucket can hold (2^31 pages of 2048 records)
  private static final long MAX_PAGE          = 1L << 30;

  CommandContext context;

  /*
   * Layout: content[bucketId][page][wordIndex], each long packs 64 consecutive bit positions.
   * page = position >>> PAGE_SHIFT, wordIndex = (position >>> 6) & (PAGE_WORDS - 1), bitInWord = position & 63.
   */
  long[][][] content = new long[INITIAL_DIRECTORY][][];

  // RIDs of linked databases, one set per link (indexed by link number): their bucket id carries the link in the high bits, so it
  // cannot index the directory above. Null until the first one is added.
  RidSet[] linked;

  long size = 0;

  // What the pages and their directories take (issue #8591)
  private long allocatedBytes = 0L;

  public RidSet() {
  }

  /**
   * @param context the command context for iterator support
   */
  public RidSet(final CommandContext context) {
    this.context = context;
  }

  @Override
  public int size() {
    return size <= Integer.MAX_VALUE ? (int) size : Integer.MAX_VALUE;
  }

  @Override
  public boolean isEmpty() {
    return size == 0L;
  }

  @Override
  public boolean contains(final Object o) {
    if (!(o instanceof RID rid))
      throw new IllegalArgumentException();
    return contains(rid.getBucketId(), rid.getPosition());
  }

  /**
   * Primitive-pair contains check. Avoids the RID wrapper allocation on hot paths.
   */
  public boolean contains(final int bucket, final long position) {
    if (size == 0L)
      return false;
    if (bucket > RID.MAX_LINK_BUCKET) {
      final RidSet set = linkedSet(bucket);
      return set != null && set.contains(RID.localBucketOf(bucket), position);
    }
    final long[] words = pageOf(bucket, position);
    // a long shift takes the low 6 bits of the position
    return words != null && (words[wordOf(position)] & (1L << position)) != 0L;
  }

  /** The page holding a position, or null when no RID of it was ever added. */
  private long[] pageOf(final int bucket, final long position) {
    if (bucket < 0 || position < 0 || bucket >= content.length)
      return null;
    final long[][] pages = content[bucket];
    final long page = position >>> PAGE_SHIFT;
    return pages != null && page < pages.length ? pages[(int) page] : null;
  }

  private static int wordOf(final long position) {
    return (int) (position >>> 6) & (PAGE_WORDS - 1);
  }

  @Override
  public Iterator<RID> iterator() {
    return new RidSetIterator(context, this);
  }

  @Override
  public Object[] toArray() {
    return new Object[0];
  }

  @Override
  public <T> T[] toArray(final T[] a) {
    return null;
  }

  @Override
  public boolean add(final RID identifiable) {
    if (identifiable == null)
      throw new IllegalArgumentException();
    return add(identifiable.getBucketId(), identifiable.getPosition());
  }

  /**
   * Primitive-pair add. Avoids the RID wrapper allocation on hot paths.
   */
  public boolean add(final int bucket, final long position) {
    if (bucket < 0 || position < 0)
      throw new IllegalArgumentException("negative RID");
    if (bucket > RID.MAX_LINK_BUCKET)
      return addLinked(bucket, position);

    long[] words = pageOf(bucket, position);
    if (words == null)
      words = createPage(bucket, position >>> PAGE_SHIFT);

    final int word = wordOf(position);
    final long mask = 1L << position;
    final long original = words[word];
    if ((original & mask) != 0L)
      return false;
    words[word] = original | mask;
    size++;
    return true;
  }

  private RidSet linkedSet(final int bucket) {
    final int link = RID.linkOf(bucket);
    return linked != null && link < linked.length ? linked[link] : null;
  }

  private boolean addLinked(final int bucket, final long position) {
    final int link = RID.linkOf(bucket);
    if (linked == null)
      linked = new RidSet[link + 1];
    else if (link >= linked.length)
      linked = Arrays.copyOf(linked, link + 1);
    if (linked[link] == null)
      linked[link] = new RidSet();

    final RidSet set = linked[link];
    final long before = set.allocatedBytes;
    final boolean added = set.add(RID.localBucketOf(bucket), position);
    allocatedBytes += set.allocatedBytes - before;
    if (added)
      size++;
    return added;
  }

  private long[] createPage(final int bucket, final long page) {
    if (page >= MAX_PAGE)
      throw new IllegalArgumentException("RID position out of range: " + (page << PAGE_SHIFT));
    if (bucket >= content.length)
      content = Arrays.copyOf(content, bucket + 1);

    long[][] pages = content[bucket];
    if (pages == null || page >= pages.length) {
      final int previous = pages == null ? 0 : pages.length;
      int length = Math.max(previous, INITIAL_DIRECTORY);
      while (length <= page)
        length *= 2;
      pages = pages == null ? new long[length][] : Arrays.copyOf(pages, length);
      content[bucket] = pages;
      allocatedBytes += (long) (length - previous) * HeapEstimator.REFERENCE_BYTES;
    }

    final long[] words = new long[PAGE_WORDS];
    pages[(int) page] = words;
    allocatedBytes += (long) PAGE_WORDS * Long.BYTES;
    return words;
  }

  @Override
  public boolean remove(final Object o) {
    if (!(o instanceof RID rid))
      throw new IllegalArgumentException();
    return remove(rid.getBucketId(), rid.getPosition());
  }

  /**
   * Primitive-pair remove. Avoids the RID wrapper allocation on hot paths.
   */
  public boolean remove(final int bucket, final long position) {
    if (bucket < 0 || position < 0)
      throw new IllegalArgumentException("negative RID");
    if (bucket > RID.MAX_LINK_BUCKET) {
      final RidSet set = linkedSet(bucket);
      if (set == null || !set.remove(RID.localBucketOf(bucket), position))
        return false;
      size--;
      return true;
    }

    final long[] words = pageOf(bucket, position);
    if (words == null)
      return false;

    final int word = wordOf(position);
    final long mask = 1L << position;
    final long original = words[word];
    if ((original & mask) == 0L)
      return false;
    words[word] = original & ~mask;
    size--;
    return true;
  }

  @Override
  public boolean containsAll(final Collection<?> c) {
    for (final Object o : c) {
      if (!contains(o)) {
        return false;
      }
    }
    return true;
  }

  @Override
  public boolean addAll(final Collection<? extends RID> c) {
    boolean added = false;
    for (final RID o : c)
      added = add(o) || added;

    return added;
  }

  @Override
  public boolean retainAll(final Collection<?> c) {
    throw new UnsupportedOperationException();
  }

  @Override
  public boolean removeAll(final Collection<?> c) {
    for (final Object o : c)
      remove(o);

    return true;
  }

  @Override
  public void clear() {
    content = new long[INITIAL_DIRECTORY][][];
    linked = null;
    size = 0;
    allocatedBytes = 0L;
  }

  /** The heap the bitmaps take: the pages holding a RID and their directories. */
  public long getAllocatedBytes() {
    return allocatedBytes;
  }
}
