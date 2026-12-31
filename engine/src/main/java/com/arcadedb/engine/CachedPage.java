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
package com.arcadedb.engine;

import com.arcadedb.database.Binary;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.CoarseClock;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;
import java.util.logging.Level;

/**
 * Contains the page content to be shared across threads.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CachedPage {
  private final PageId pageId;
  private final Binary content;
  private final int    size;
  private       int    version;
  private       long   lastAccessed = System.currentTimeMillis();
  // #10654: built on first use, and it captures the version and the content size then. That holds because a cached page never
  // changes them after it is published: loadMetadata() runs in PageManager.loadPage BEFORE the page enters the read cache, and the
  // CachedPage(page, false) constructor, which shares the MutablePage's Binary instead of copying it, is used only by the
  // synchronous flush, after which that page is never modified. A new writer of either breaks the shared view.
  private volatile ImmutablePage sharedView;
  // The bulk scan that loaded this page into the cache, until any other reader touches it (issue #11011). A plain field: a
  // stale read only delays a promotion or lets the eviction take the page a little earlier, both harmless
  private          PageManager.BulkScan loadedByBulkScan;

  public CachedPage(final MutablePage page, final boolean copyBuffer) {
    this.pageId = page.pageId;
    if (copyBuffer && page.isPublished())
      // #8492: a committed transaction's page is final (MutablePage.markPublished), so sharing its array is safe and
      // saves copying the whole page - 64KB for a bucket page, 256KB for an index page - on every commit. The Binary
      // is still a new one: a Binary carries a read position, and the flush thread moves the page's own while it
      // writes it out.
      this.content = new Binary(page.content.getContent(), page.content.size());
    else if (copyBuffer) {
      // Deep copy: duplicate the full backing array so the cached copy is completely independent
      // from the original MutablePage. Binary.copy() only creates a new ByteBuffer view over the
      // SAME array, which is not safe when the original page is still written after it is published, as the index
      // compaction does with the page it keeps filling.
      final byte[] srcArray = page.content.getContent();
      final byte[] copied = Arrays.copyOf(srcArray, srcArray.length);
      this.content = new Binary(copied, page.content.size());
    } else {
      this.content = page.content;
    }
    this.size = page.size;
    this.version = page.version;
  }

  public CachedPage(final PageManager pageManager, final PageId pageId, final int size) {
    this.pageId = pageId;
    this.content = new Binary(size).setAutoResizable(false);
    this.size = size;
  }

  /** A page read into {@code buffer}, which the read overwrites whole: the array a scan reuses (issue #16310). */
  CachedPage(final PageId pageId, final byte[] buffer) {
    this.pageId = pageId;
    this.content = new Binary(buffer);
    this.size = buffer.length;
  }

  public void loadMetadata() {
    assert sharedView == null : "metadata of " + pageId + " reloaded after its shared view captured it (#10654)";
    version = content.getInt(BasePage.PAGE_VERSION_OFFSET);
    int contentSize = content.getInt(BasePage.PAGE_CONTENTSIZE_OFFSET);
    if (contentSize < 0 || contentSize > size) {
      // Corrupted page metadata - clamp to physical page size and log a warning
      LogManager.instance().log(this, Level.WARNING,
          "Page %s has invalid content size %d (physical size %d), clamping to physical size", pageId, contentSize, size);
      contentSize = size;
    }
    content.size(contentSize);
  }

  public ImmutablePage useAsImmutable() {
    return new ImmutablePage(pageId, size, content.getContent(), version, content.size());
  }

  /**
   * The one view of this page every thread shares, built on first use and kept (#10654): the same bytes, version and content
   * size as {@link #useAsImmutable()}, for a reader that reads at absolute positions. See {@link SharedImmutablePage} for what it
   * answers that a per-call view does not. Two threads that race on the first use may each build one, and both are correct:
   * the field is volatile, so a view is never seen before its fields are.
   */
  public ImmutablePage getSharedImmutableView() {
    ImmutablePage view = sharedView;
    if (view == null) {
      view = new SharedImmutablePage(pageId, size, content.getContent(), version, content.size());
      sharedView = view;
    }
    return view;
  }

  /** The shared view if one was built, without building it. For tests. */
  ImmutablePage peekSharedImmutableView() {
    return sharedView;
  }

  /**
   * The byte {@code readByte(index)} answers on a view of this page ({@link #useAsImmutable()}), without building the view.
   * It reads the backing array, which a view wraps whole, so it neither depends on nor moves the position of the shared buffer
   * and is safe from many threads at once. For a reader that reads single values at absolute positions (#10654).
   * <p>
   * There is no bounds check beyond the array's own {@link ArrayIndexOutOfBoundsException}. The one caller, the bloom filter
   * probe, catches every failure and answers "might contain" (TRUE), so an index out of range never hides a key.
   */
  public byte readByte(final int index) {
    return content.getContent()[BasePage.PAGE_HEADER_SIZE + index];
  }

  public MutablePage useAsMutable() {
    return useAsMutable(null);
  }

  /**
   * The same private copy, written into {@code recycled} when that is an array of the page's length, instead of into a new one: for a
   * caller that owns an array nothing reads any more, such as the stale image of a page it is about to replace.
   */
  public MutablePage useAsMutable(final byte[] recycled) {
    final byte[] array = this.content.getByteBuffer().array();
    final byte[] copy;
    if (recycled != null && recycled.length == array.length) {
      System.arraycopy(array, 0, recycled, 0, array.length);
      copy = recycled;
    } else
      // COPY THE CONTENT, SO CHANGES DOES NOT AFFECT IMMUTABLE COPY
      copy = Arrays.copyOf(array, array.length);
    return new MutablePage(pageId, size, copy, version, content.size());
  }

  public long getLastAccessed() {
    return lastAccessed;
  }

  /** The bulk scan that loaded this page and is its only reader so far, or null. */
  PageManager.BulkScan getLoadedByBulkScan() {
    return loadedByBulkScan;
  }

  void setLoadedByBulkScan(final PageManager.BulkScan scan) {
    this.loadedByBulkScan = scan;
  }

  public void updateLastAccesses() {
    // #8523: THE COARSE CLOCK, AND A WRITE ONLY WHEN IT TICKED: THIS RUNS ON EVERY PAGE ACCESS, AND THREADS READING THE SAME
    // PAGE WOULD OTHERWISE FIGHT OVER ITS CACHE LINE EVERY TIME. THE EVICTION ORDERS PAGES BY IT, FOR WHICH 10MS IS PLENTY
    final long now = CoarseClock.currentTimeMillis();
    if (lastAccessed != now)
      lastAccessed = now;
  }

  public PageId getPageId() {
    return pageId;
  }

  public long getPhysicalSize() {
    return size;
  }

  public ByteBuffer getByteBuffer() {
    return content.getByteBuffer();
  }

  public int getVersion() {
    return version;
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o)
      return true;
    if (o == null || getClass() != o.getClass())
      return false;

    final CachedPage other = (CachedPage) o;

    if (!Objects.equals(pageId, other.pageId))
      return false;

    return version == other.version;
  }

  @Override
  public int hashCode() {
    return pageId.hashCode();
  }

  @Override
  public String toString() {
//    final byte[] c = content.getByteBuffer().array();
//    final Checksum crc32 = new CRC32();
//    crc32.update(c, 0, c.length);
//    return pageId.toString() + " v=" + version + " crc=" + crc32.getValue() + " records=" + content.getShort(8);
    return pageId.toString() + " v=" + version;
  }
}
