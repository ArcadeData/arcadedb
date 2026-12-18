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
package com.arcadedb.graph;

import com.arcadedb.database.RID;

import java.util.NoSuchElementException;

/**
 * Iterator that returns connected vertex RIDs from edge segments without loading vertex records.
 * This is the fastest way to enumerate neighbor RIDs when no edge type filtering is needed.
 * <p>
 * For a user who holds a read rule the entries are checked against it, which loads the edge record (when it has one) and the vertex:
 * an entry that leads to a record the user may not read is passed over, as {@link VertexIterator} does. The walk makes no
 * difference for any other user.
 */
public class RIDIterator extends ResettableIteratorBase<RID> implements EdgeEntryRIDIterator {
  // THE ENTRY AT currentPosition WAS CHECKED AGAINST THE READ RULES AND MAY BE HANDED OUT (ONLY UNDER A READ RULE)
  private boolean entryChecked;

  public RIDIterator(final EdgeSegment current) {
    this(current, true);
  }

  /** @param enforceReadRules false for a walk of the engine's own, see {@link ResettableIteratorBase} */
  RIDIterator(final EdgeSegment current, final boolean enforceReadRules) {
    super(null, current, enforceReadRules);
  }

  @Override
  public boolean hasNext() {
    while (true) {
      if (currentContainer == null)
        return false;

      if (currentPosition.get() < currentContainer.getUsed()) {
        if (!readRules || entryChecked)
          return true;

        // LOOK AT THE ENTRY WITHOUT CONSUMING IT: THE CURSOR STAYS ON IT WHEN IT IS READABLE, SO NO STATE BUT THE CURSOR
        // DESCRIBES THE WALK (countEntries() RESTORES THE CURSOR)
        final int begin = currentPosition.get();
        final RID edge = currentContainer.getRID(currentPosition);
        final RID vertex = currentContainer.getRID(currentPosition);
        if (entryReadable(edge, vertex)) {
          currentPosition.set(begin);
          entryChecked = true;
          return true;
        }
        continue;
      }

      if (moveToPreviousChunk() == null)
        return false;

      currentPosition.set(MutableEdgeSegment.CONTENT_START_POSITION);
    }
  }

  @Override
  public RID next() {
    if (!hasNext())
      throw new NoSuchElementException();

    entryChecked = false;
    lastEntryAt(currentContainer, currentPosition.get());
    currentContainer.skipRID(currentPosition); // the edge RID, decoded only if getEdgeRID() is asked
    final RID rid = currentContainer.getRID(currentPosition);

    ++browsed;
    return rid;
  }

  @Override
  public RID getEdgeRID() {
    return lastEntryEdgeRID();
  }

  @Override
  public void reset() {
    super.reset();
    entryChecked = false;
  }
}
