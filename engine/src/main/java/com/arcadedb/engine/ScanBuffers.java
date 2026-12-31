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

import com.arcadedb.database.BasicDatabase;

import java.util.ArrayList;
import java.util.List;

/**
 * The memory one bucket scan reads through, reused as the scan moves on, so that what it allocates does not grow with the bucket (issue
 * #16310). Owned by one {@link BucketIterator} and used by one thread at a time.
 * <p>
 * <b>Page ring.</b> A bucket too large for the page cache is read through a small ring of pages of its own once the cache is full,
 * instead of evicting everybody's pages to cache its own and evict them again a moment later. The ring is direct-mapped by page
 * number: a scan reads consecutive pages, so a page stays for as many pages as the ring has slots, which is what lets the scan find again
 * the continuation chunks it has just read to assemble a record. The ring doubles, up to a limit, for a record that spans more.
 * <p>
 * A page of the ring is answered only while it is still the newest committed one: {@link PageManager} records the count of publications
 * of its stripe it was read at, and reads it again once that count moved. So the ring never shows a scan an older state than the page
 * cache would.
 * <p>
 * <b>Reuse of a page buffer.</b> A record that fits its page is a view of the page's array, so the array can be written again only when no
 * such record is left. {@link ScanPage#users} counts them: one for each record the scan handed over, taken back by {@link #recycle} when
 * the consumer says it is done with it. A page read by anybody but the scan itself is never reused ({@link #KEPT}), so forgetting a
 * reader costs an allocation and never a wrong read. A page that leaves the ring waits in {@link #retired} for the next moment the
 * scan holds no page, since the walk of a chain in progress may still have a view of it.
 * <p>
 * <b>Record buffers.</b> A record that spans several pages is assembled in an array of its own, which {@link #recycle} takes back for the
 * next one.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class ScanBuffers {
  static final         int MIN_PAGES          = 8;
  static final         int MAX_PAGES          = 256;
  /** A scan may take this fraction of what is left of the read-ahead pool. */
  private static final int POOL_SHARE         = 32;
  /** More users than a page has records: a page with these is never reused. */
  private static final int KEPT               = 1 << 30;
  /** The records of a batch are given back one by one while the next batch is not read yet, so this is about a batch of them. */
  private static final int MAX_RECORD_BUFFERS = 128;

  /** One page of the ring. */
  static final class ScanPage {
    final CachedPage page;
    final byte[]     array;
    // THE PUBLICATIONS OF THE STRIPE OF THE PAGE WHEN IT WAS READ, SEE PageManager.publicationsStarted
    final int        publications;
    int              users;
    int              retiredInBatch;

    private ScanPage(final CachedPage page, final int publications) {
      this.page = page;
      this.array = page.getByteBuffer().array();
      this.publications = publications;
    }

    /** Somebody the scan knows nothing about reads the page: its array is left to the garbage collector. */
    void keep() {
      users = KEPT;
    }
  }

  private final BasicDatabase                   database;
  private final int                             fileId;
  private final int                             pageSize;
  private final int                             maxPages;
  // WHETHER THE PAGES THE CACHE HAS NO ROOM FOR GO THROUGH THE RING. THE RECORD BUFFERS ARE REUSED EITHER WAY
  private final boolean                         bypassingCache;
  private final ScanReadAheadBudget.Reservation reservation;

  private       ScanPage[]     ring;
  private final List<ScanPage> retired      = new ArrayList<>();
  private final List<byte[]>   freePages    = new ArrayList<>();
  private       int            reservedPages;
  private volatile boolean     released;
  // THE PAGE THE SCAN IS AT: THE ONES PAST IT ARE STILL TO BE SCANNED
  private       int            scanPosition = -1;
  private       int            batch;

  private final boolean        reusingRecords;
  // THE ARRAYS OF THE MULTI-PAGE RECORDS READ AND NOT RECYCLED YET, IN THE ORDER THEY WERE READ
  private final List<byte[]>   lent         = new ArrayList<>();
  private final List<byte[]>   freeRecords  = new ArrayList<>();

  /**
   * @param owner          who the memory of the ring is accounted for: it goes back to the read-ahead pool when the owner is collected
   * @param bypassingCache whether the pages the cache has no room for are read through the ring
   * @param reusingRecords whether the consumer gives the records back with {@link #recycle}
   */
  ScanBuffers(final Object owner, final BasicDatabase database, final int fileId, final int pageSize, final boolean bypassingCache,
      final boolean reusingRecords) {
    this.database = database;
    this.fileId = fileId;
    this.pageSize = pageSize;
    this.bypassingCache = bypassingCache;
    this.reusingRecords = reusingRecords;
    this.reservation = bypassingCache && ScanReadAheadBudget.isEnabled() ? ScanReadAheadBudget.newReservation(owner) : null;
    final long share = ScanReadAheadBudget.getAvailableBytes() / POOL_SHARE / pageSize;
    this.maxPages = Integer.highestOneBit((int) Math.clamp(share, MIN_PAGES, MAX_PAGES));
  }

  boolean isBypassingCache() {
    return bypassingCache;
  }

  boolean isBypassingCache(final PageId pageId) {
    return bypassingCache && isOf(pageId);
  }

  boolean isOf(final PageId pageId) {
    return pageId.getFileId() == fileId && database.equals(pageId.getDatabase());
  }

  // ---------------------------------------------------------------------------------------------------------------
  // PAGES
  // ---------------------------------------------------------------------------------------------------------------

  /** The page of the ring, whatever was published since it was read, or null. */
  ScanPage get(final PageId pageId) {
    if (ring == null)
      return null;
    final ScanPage found = ring[pageId.getPageNumber() & ring.length - 1];
    return found != null && found.page.getPageId().equals(pageId) ? found : null;
  }

  /** An array for the next page: one no record refers to any more, or a new one. */
  byte[] takePageBuffer(final int size) {
    if (size == pageSize && !freePages.isEmpty())
      return freePages.removeLast();
    if (reservation != null && reservedPages < (ring != null ? ring.length : MIN_PAGES)) {
      ++reservedPages;
      reservation.reserve(pageSize);
    }
    return new byte[size];
  }

  /** Gives back an array nobody read. */
  void returnPageBuffer(final byte[] array) {
    if (array.length == pageSize && freePages.size() < maxPages)
      freePages.add(array);
  }

  /** @param ownArray whether the page is in an array {@link #takePageBuffer} gave, rather than in one somebody else has too */
  ScanPage put(final CachedPage page, final int publications, final boolean ownArray) {
    if (ring == null)
      ring = new ScanPage[MIN_PAGES];

    final int pageNumber = page.getPageId().getPageNumber();
    ScanPage replaced = ring[pageNumber & ring.length - 1];
    while (replaced != null && replaced.page.getPageId().getPageNumber() != pageNumber && ring.length < maxPages
        && replaced.page.getPageId().getPageNumber() > scanPosition) {
      // A PAGE STILL TO BE SCANNED WOULD BE LOST, AND READ TWICE: THE RECORD SPANS MORE PAGES THAN THE RING HAS
      grow();
      replaced = ring[pageNumber & ring.length - 1];
    }

    // A WALK OF A VERY LONG CHAIN RETIRES ANY NUMBER OF PAGES BEFORE THE SCAN CAN REUSE THEM: THE REST ARE LEFT TO THE COLLECTOR
    if (replaced != null && retired.size() < ring.length) {
      replaced.retiredInBatch = batch;
      retired.add(replaced);
    }

    final ScanPage added = new ScanPage(page, publications);
    if (!ownArray)
      added.keep();
    ring[pageNumber & ring.length - 1] = added;
    return added;
  }

  private void grow() {
    final ScanPage[] larger = new ScanPage[ring.length * 2];
    for (final ScanPage page : ring)
      if (page != null)
        larger[page.page.getPageId().getPageNumber() & larger.length - 1] = page;
    ring = larger;
  }

  /** The scan starts a batch. The last record of the one before may still be on its way to the consumer. */
  void startBatch() {
    ++batch;
    if (released) {
      // THE SCAN GOES ON AFTER ITS READ-AHEAD WAS GIVEN BACK: THE RING IS STILL THERE, AND COUNTS AGAIN
      released = false;
      if (reservation != null) {
        reservation.release();
        reservation.reserve((long) reservedPages * pageSize);
      }
    }
    if (lent.size() > 1)
      // THE OTHERS WERE HANDED OVER AND NOT GIVEN BACK: THE CONSUMER KEPT THEM
      lent.subList(0, lent.size() - 1).clear();
  }

  /** The scan holds no page and is about to read {@code nextPage}: the arrays of the retired pages without users can be written again. */
  void moveTo(final int nextPage) {
    scanPosition = nextPage;
    if (retired.isEmpty())
      return;
    int kept = 0;
    for (int i = 0; i < retired.size(); i++) {
      final ScanPage page = retired.get(i);
      if (page.users == 0)
        returnPageBuffer(page.array);
      else if (page.users < KEPT && page.retiredInBatch >= batch - 1)
        retired.set(kept++, page);
      // OTHERWISE A RECORD OF THE PAGE WAS KEPT BY ITS CONSUMER, AND THE PAGE GOES WITH IT
    }
    retired.subList(kept, retired.size()).clear();
  }

  /** Whether a page went through the ring, or a record buffer was handed over: without either there is nothing to count or give back. */
  boolean hasMemoryInUse() {
    return ring != null || !lent.isEmpty();
  }

  /** A record handed to the consumer is a view of {@code array}, the content of the page {@code pageNumber}. */
  void addUser(final int pageNumber, final byte[] array) {
    final ScanPage page = find(pageNumber, array);
    if (page != null && page.users < KEPT)
      ++page.users;
  }

  /** Somebody the scan does not know of holds {@code array}: a multi-page record, or a view of the content of the page {@code pageNumber}. */
  void keep(final int pageNumber, final byte[] array) {
    for (int i = lent.size() - 1; i >= 0; i--)
      if (lent.get(i) == array) {
        lent.remove(i);
        return;
      }
    final ScanPage page = find(pageNumber, array);
    if (page != null)
      page.keep();
  }

  private ScanPage find(final int pageNumber, final byte[] array) {
    if (ring == null)
      return null;
    final ScanPage current = ring[pageNumber & ring.length - 1];
    if (current != null && current.array == array)
      return current;
    for (int i = retired.size() - 1; i >= 0; i--)
      if (retired.get(i).array == array)
        return retired.get(i);
    return null;
  }

  // ---------------------------------------------------------------------------------------------------------------
  // RECORDS
  // ---------------------------------------------------------------------------------------------------------------

  /** An array of at least {@code size} bytes for a multi-page record, or null when the records are not given back. */
  byte[] takeRecordBuffer(final int size) {
    if (!reusingRecords)
      return null;
    byte[] array = null;
    for (int i = freeRecords.size() - 1; i >= 0 && array == null; i--)
      // NOT ONE MUCH LARGER THAN THE RECORD: A RECORD THE CONSUMER KEEPS WOULD HOLD ALL OF IT
      if (freeRecords.get(i).length >= size && freeRecords.get(i).length / 2 <= size)
        array = freeRecords.remove(i);
    if (array == null)
      // SOME ROOM TO SPARE, SO THE NEXT RECORD FITS WHEN IT IS SLIGHTLY LARGER
      array = new byte[(int) Math.min((long) size + (size >> 3), Integer.MAX_VALUE - 8L)];
    lent.add(array);
    return array;
  }

  int getLentRecords() {
    return lent.size();
  }

  /** Leaves to the collector the arrays taken since there were {@code count}, but the one of the record that was read, if any. */
  void forgetLentSince(final int count, final byte[] record) {
    for (int i = lent.size() - 1; i >= count; i--)
      if (lent.get(i) != record)
        lent.remove(i);
  }

  /** The consumer keeps no reference to the record of the page {@code pageNumber} whose content is in {@code array}. */
  void recycle(final int pageNumber, final byte[] array) {
    for (int i = 0; i < lent.size(); i++)
      if (lent.get(i) == array) {
        lent.remove(i);
        if (freeRecords.size() == MAX_RECORD_BUFFERS)
          freeRecords.removeFirst();
        freeRecords.add(array);
        return;
      }
    final ScanPage page = find(pageNumber, array);
    if (page != null && page.users > 0 && page.users < KEPT)
      --page.users;
  }

  /**
   * The scan is over, or its caller stopped it: what it holds no longer counts in the read-ahead pool. The caller may be another thread
   * than the one that scans, so nothing else is touched: the buffers go with the scan.
   */
  void release() {
    if (reservation != null)
      reservation.release();
    // LAST: A BATCH THAT STARTS IN THE MEANTIME WOULD COUNT THE RING AGAIN BEFORE IT IS GIVEN BACK, AND NOBODY WOULD COUNT IT AFTER
    released = true;
  }
}
