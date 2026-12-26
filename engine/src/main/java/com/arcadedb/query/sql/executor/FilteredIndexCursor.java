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

import com.arcadedb.database.Identifiable;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.serializer.BinaryComparator;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.function.Predicate;

/**
 * The entries of another cursor whose keys pass a test: a seek that reads more keys than the ones looked up (issue #15884).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class FilteredIndexCursor implements IndexCursor {
  private final IndexCursor         source;
  private final Predicate<Object[]> filter;
  private       Identifiable        next;
  private       Object[]            nextKeys;
  private       float               nextScore;
  private       Identifiable        current;
  private       Object[]            currentKeys;
  private       float               currentScore;

  FilteredIndexCursor(final IndexCursor source, final Predicate<Object[]> filter) {
    this.source = source;
    this.filter = filter;
  }

  @Override
  public boolean hasNext() {
    while (next == null && source.hasNext()) {
      final Identifiable entry = source.next();
      // a range answers null at its tail when the keys left are all deleted
      if (entry == null)
        continue;
      final Object[] keys = source.getKeys();
      if (!filter.test(keys))
        continue;
      next = entry;
      nextKeys = keys;
      nextScore = source.getFloatScore();
    }
    return next != null;
  }

  @Override
  public Identifiable next() {
    if (!hasNext())
      throw new NoSuchElementException();
    current = next;
    currentKeys = nextKeys;
    currentScore = nextScore;
    next = null;
    return current;
  }

  @Override
  public Iterator<Identifiable> iterator() {
    return this;
  }

  @Override
  public Object[] getKeys() {
    return currentKeys;
  }

  @Override
  public Identifiable getRecord() {
    return current;
  }

  @Override
  public int getScore() {
    return (int) currentScore;
  }

  @Override
  public float getFloatScore() {
    return currentScore;
  }

  @Override
  public long estimateSize() {
    return source.estimateSize();
  }

  @Override
  public BinaryComparator getComparator() {
    return source.getComparator();
  }

  @Override
  public byte[] getBinaryKeyTypes() {
    return source.getBinaryKeyTypes();
  }

  @Override
  public void close() {
    source.close();
  }
}
