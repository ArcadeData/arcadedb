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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.LongRangeList;

import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Makes the records a row holds answer what they hold now, for a row that is read after another part of the statement has written.
 * <p>
 * A node reached by a relationship is a record whose content is read when it is first asked for. Read after a later write, it is not
 * found when that write deleted it, and may answer the content the write left when it changed it, while a node a scan or a predicate
 * loaded answers what was read. Loading it as the row is produced makes every row answer what was read (issue #16027).
 * <p>
 * A node the statement wrote is the working copy of the transaction, which the next write of the node changes in place: the row is
 * given a {@link MutableDocument#snapshot()} of it instead, the same node to the clauses that read the row (issue #16124).
 * <p>
 * A list, a map or a path is rebuilt only when it holds a record that is replaced, and never changed in place: the statement may hold
 * it elsewhere. A list, a map or a written record that consecutive rows share is looked at once. Only what the previous row held is
 * remembered, so nothing the rows let go of is retained. One instance serves rows no write comes between. Not thread-safe.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class LazyRecordLoader {
  // What the row answers in place of the lists, maps and written records the previous row held, and of the ones met in the current row,
  // by identity (itself when nothing in it is replaced): null until a row holds one
  private IdentityHashMap<Object, Object> previous;
  private IdentityHashMap<Object, Object> current;
  // Stops the walk of a large value when the statement is terminated or its deadline has passed
  private final WorkGuard                 guard;
  private int                             visited;

  public LazyRecordLoader(final WorkGuard guard) {
    this.guard = guard;
  }

  /** Keeps the records {@code row} holds as they are: the one it is, and the ones in its values, at any depth of a list, a map or a path. */
  public void load(final Result row) {
    // A row that is only a record holds no other: its values are the properties of the record
    if (!(row instanceof ResultInternal internal && ResultInternal.isPlainRecordRow(internal)))
      for (final String name : row.getPropertyNames()) {
        final Object value = row.getProperty(name);
        final Object kept = keep(value);
        if (kept != value) // NOPMD: by identity, as keep() answers an unchanged value
          ((ResultInternal) row).setProperty(name, kept);
      }

    if (row.isElement()) {
      final Document element = row.getElement().orElse(null);
      final Document kept = keepRecord(element);
      if (kept != element) // NOPMD: by identity, as keepRecord() answers an unchanged record
        ((ResultInternal) row).setElement(kept);
    }

    if (current != null) {
      final IdentityHashMap<Object, Object> walked = previous;
      previous = current;
      current = walked;
      if (walked != null)
        walked.clear();
    }
  }

  /** {@code value} holding only records no later write changes, or {@code value} itself when it holds none that has to be replaced. */
  private Object keep(final Object value) {
    guard.checkPeriodically(visited++);
    if (value instanceof Document document)
      return keepRecord(document);
    if (value instanceof TraversalPath path)
      return path.withRecords(this::keepRecord);
    return isContainer(value) ? keepContainer(value) : value;
  }

  private static boolean isContainer(final Object value) {
    // A lazy range holds numbers only: walking it would cost its whole length for nothing
    return value instanceof Map<?, ?> || value instanceof Collection<?> && !(value instanceof LongRangeList);
  }

  /** Walks a list or a map with a stack of its own: a value may be nested to any depth. */
  private Object keepContainer(final Object value) {
    final Object known = known(value);
    if (known != null)
      return known;

    Walk walk = new Walk(value, null);
    while (true) {
      if (walk.hasNext()) {
        final Object element = walk.next();
        if (!isContainer(element)) {
          walk.answer(keep(element));
          continue;
        }
        guard.checkPeriodically(visited++);
        final Object answered = known(element);
        if (answered != null)
          walk.answer(answered);
        else
          walk = new Walk(element, walk);
        continue;
      }

      final Object kept = walk.kept();
      remember(walk.container, kept);
      if (walk.outer == null)
        return kept;
      walk = walk.outer;
      walk.answer(kept);
    }
  }

  private Document keepRecord(final Document document) {
    final Object known = known(document);
    if (known != null)
      return (Document) known;
    try {
      final Document kept;
      if (document instanceof MutableDocument written)
        kept = snapshotOf(written);
      else if (document instanceof ImmutableDocument record && record.loadContent())
        kept = record.withExternalValues();
      else
        return document;
      if (kept != document) // NOPMD: by identity, only a record that is replaced is remembered
        remember(document, kept);
      return kept;
    } catch (final RecordNotFoundException | ConcurrentModificationException | DatabaseLinkException e) {
      // It cannot be read already now, as when its own branch deleted it: the row still holds it, and whoever reads its content is
      // told why, as before
    }
    return document;
  }

  private static Document snapshotOf(final MutableDocument written) {
    final RID rid = written.getIdentity();
    // An embedded document is content of its owner, and a lightweight relationship holds none
    return rid == null || rid.getPosition() < 0 || written instanceof EmbeddedDocument ? written : written.snapshot();
  }

  /** What was answered for {@code held} in this row or in the previous one, or null when neither held it. */
  private Object known(final Object held) {
    Object answer = current != null ? current.get(held) : null;
    if (answer == null && previous != null) {
      answer = previous.get(held);
      if (answer != null)
        remember(held, answer);
    }
    return answer;
  }

  private void remember(final Object held, final Object answer) {
    if (current == null)
      current = new IdentityHashMap<>();
    current.put(held, answer);
  }

  /** The walk of one list or map, and the copy of it that is made at the first element that is replaced. */
  private static final class Walk {
    private final Object        container;
    private final Walk          outer;
    private final Iterator<?>   elements;
    private int                 position = -1;
    private Object              key;
    private Object              element;
    private List<Object>        values;
    private Map<Object, Object> entries;

    private Walk(final Object container, final Walk outer) {
      this.container = container;
      this.outer = outer;
      this.elements = container instanceof Map<?, ?> map ? map.entrySet().iterator() : ((Collection<?>) container).iterator();
    }

    private boolean hasNext() {
      return elements.hasNext();
    }

    private Object next() {
      ++position;
      element = elements.next();
      if (container instanceof Map<?, ?>) {
        final Map.Entry<?, ?> entry = (Map.Entry<?, ?>) element;
        key = entry.getKey();
        element = entry.getValue();
      }
      return element;
    }

    private void answer(final Object kept) {
      if (kept == element) // NOPMD: by identity, an unchanged element is itself
        return;
      if (container instanceof Map<?, ?> map) {
        if (entries == null)
          entries = new LinkedHashMap<>(map);
        entries.put(key, kept);
      } else {
        if (values == null)
          values = new ArrayList<>((Collection<?>) container);
        values.set(position, kept);
      }
    }

    private Object kept() {
      if (entries != null)
        return entries;
      if (values != null)
        return container instanceof Set<?> ? new LinkedHashSet<>(values) : values;
      return container;
    }
  }
}
