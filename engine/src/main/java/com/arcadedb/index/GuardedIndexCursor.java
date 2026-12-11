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

import com.arcadedb.database.Identifiable;
import com.arcadedb.serializer.BinaryComparator;

import java.util.Iterator;

/**
 * A streaming cursor over a {@link TypeIndex} that refuses to answer once the index is no longer the one it opened (issue #14062).
 * <p>
 * The cursors of {@link TypeIndex#range} and {@link TypeIndex#iterator} read the sub-indexes the index has as they go. A DROP INDEX
 * takes them away one at a time while the index still answers as valid, a CREATE or REBUILD INDEX fills them one bucket at a time:
 * a cursor open meanwhile goes on without the entries of the ones missing and ends early, with no error, which a consumer takes for
 * "that is all there is". A lookup can check the index once it has collected its entries ({@link TypeIndex#getForQuery}); a stream
 * cannot wait for its end, because a consumer that stops at the first answer it likes (a {@code LIMIT}, a {@code max()}) never
 * reaches it, and what it was handed before may already be missing entries.
 * <p>
 * So every call checks, AFTER it has read: what a call returns was then read from the very sub-indexes the cursor opened on, and the
 * end of the stream is never trusted unless the index was unchanged right after it. A change is raised as a
 * {@link StaleIndexException}, which every reader plans its statement again on ({@link TypeIndex#isStaleRead}); whatever the
 * sub-index cursors fail with once their files are gone ("File with id n was not found") is that same signal.
 * <p>
 * A check is three volatile reads, no copy of the sub-index list, and no allocation.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class GuardedIndexCursor implements IndexCursor {
  private final TypeIndex   index;
  private final IndexCursor delegate;
  private final long        changes;

  /**
   * @param changes the value of the index's sub-index change counter before {@code delegate} was opened
   */
  GuardedIndexCursor(final TypeIndex index, final IndexCursor delegate, final long changes) {
    this.index = index;
    this.delegate = delegate;
    this.changes = changes;
  }

  /** Raises the {@link StaleIndexException} of a cursor whose index changed since it was opened, closing what it holds. */
  void verify() {
    if (!index.isStableSince(changes)) {
      delegate.close();
      throw new StaleIndexException("Index '" + index.getName() + "' was dropped or rebuilt while it was read");
    }
  }

  /** What a failure of the sub-index cursors means: a stale index when it is no longer the one opened, the failure otherwise. */
  private RuntimeException refused(final RuntimeException e) {
    if (e instanceof IndexException)
      return e;
    if (!index.isStableSince(changes) || TypeIndex.isStaleRead(index, e)) {
      delegate.close();
      return new StaleIndexException("Index '" + index.getName() + "' was dropped or rebuilt while it was read", e);
    }
    return e;
  }

  @Override
  public boolean hasNext() {
    final boolean more;
    try {
      more = delegate.hasNext();
    } catch (final RuntimeException e) {
      throw refused(e);
    }
    verify();
    return more;
  }

  @Override
  public Identifiable next() {
    final Identifiable entry;
    try {
      entry = delegate.next();
    } catch (final RuntimeException e) {
      throw refused(e);
    }
    verify();
    return entry;
  }

  @Override
  public Object[] getKeys() {
    return delegate.getKeys();
  }

  @Override
  public Identifiable getRecord() {
    return delegate.getRecord();
  }

  @Override
  public int getScore() {
    return delegate.getScore();
  }

  @Override
  public float getFloatScore() {
    return delegate.getFloatScore();
  }

  @Override
  public String dumpStats() {
    return delegate.dumpStats();
  }

  @Override
  public BinaryComparator getComparator() {
    return delegate.getComparator();
  }

  @Override
  public byte[] getBinaryKeyTypes() {
    return delegate.getBinaryKeyTypes();
  }

  @Override
  public long estimateSize() {
    return delegate.estimateSize();
  }

  @Override
  public Iterator<Identifiable> iterator() {
    return this;
  }

  @Override
  public void close() {
    delegate.close();
  }
}
