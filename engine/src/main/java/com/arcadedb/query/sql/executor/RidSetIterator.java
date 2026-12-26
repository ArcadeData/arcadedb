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

import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * Iterator that walks a {@link RidSet}'s bitmap and materialises a fresh {@link RID} per set bit. Sparse regions are skipped in O(1) per zero-word using
 * {@link Long#numberOfTrailingZeros(long)}, so iteration cost scales with the number of present bits rather than the max offset range.
 *
 * @author Luigi Dell'Aquila
 */
public class RidSetIterator implements Iterator<RID> {

  final CommandContext context;
  private final RidSet set;

  // The word whose unconsumed bits are in remainingWord: content[currentBucket][currentPage][currentWord], where content is the one
  // of the set itself (link 0) or of the set of the currentLink linked database
  private long[][][] content;
  private int  currentLink   = 0;
  private int  currentBucket = 0;
  private int  currentPage   = 0;
  // -1 before the first word of a page is read
  private int  currentWord   = -1;
  private long remainingWord = 0L;
  private int  nextBit       = -1;

  RidSetIterator(final CommandContext context, final RidSet set) {
    this.context = context;
    this.set = set;
    this.content = set.content;
    advance();
  }

  @Override
  public boolean hasNext() {
    return nextBit >= 0;
  }

  @Override
  public RID next() {
    if (nextBit < 0)
      throw new NoSuchElementException();
    final long position = ((long) currentPage * RidSet.PAGE_WORDS + currentWord) * Long.SIZE + nextBit;
    final int bucket = currentLink == 0 ? currentBucket : RID.linkedBucketId(currentLink, currentBucket);
    final RID result = RID.create(context != null ? context.getDatabase() : null, bucket, position);
    // Clear the bit we just returned, then advance to the next set bit.
    remainingWord &= remainingWord - 1;
    advance();
    return result;
  }

  private void advance() {
    // First try to consume more bits in the word we already have.
    if (remainingWord != 0L) {
      nextBit = Long.numberOfTrailingZeros(remainingWord);
      return;
    }

    // Otherwise walk forward through words / pages / buckets / linked databases until we find a non-zero word.
    do {
      while (currentBucket < content.length) {
        final long[][] pages = content[currentBucket];
        if (pages != null) {
          while (currentPage < pages.length) {
            final long[] words = pages[currentPage];
            if (words != null) {
              while (++currentWord < words.length) {
                final long w = words[currentWord];
                if (w != 0L) {
                  remainingWord = w;
                  nextBit = Long.numberOfTrailingZeros(w);
                  return;
                }
              }
            }
            currentPage++;
            currentWord = -1;
          }
        }
        currentBucket++;
        currentPage = 0;
        currentWord = -1;
      }
    } while (nextLinkedSet());

    nextBit = -1;
  }

  private boolean nextLinkedSet() {
    final RidSet[] linked = set.linked;
    while (linked != null && currentLink + 1 < linked.length) {
      final RidSet next = linked[++currentLink];
      if (next != null) {
        content = next.content;
        currentBucket = 0;
        currentPage = 0;
        currentWord = -1;
        return true;
      }
    }
    return false;
  }
}
