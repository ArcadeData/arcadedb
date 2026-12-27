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
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.utility.LongRangeList;

import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Loads the content of the records a row holds, for a row that is read after another part of the statement has written (issue #16027).
 * <p>
 * A node reached by a relationship is a record whose content is read when it is first asked for. Read after a later write, it is not
 * found when that write deleted it, and may answer the content the write left when it changed it, while a node a scan or a predicate
 * loaded answers what was read. Loading it as the row is produced makes every row answer what was read.
 * <p>
 * The records are loaded in place: the row, its lists, its maps and its paths stay the same objects. A list or a map that
 * consecutive rows share is walked once. Only the containers of the previous row are remembered, so nothing the rows let go of is
 * retained. Not thread-safe.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class LazyRecordLoader {
  // The lists and maps the previous row held, and the ones met in the current row, by identity: null until a row holds one
  private Set<Object> previous;
  private Set<Object> current;

  /** Loads the records {@code row} holds: the one it is, or the ones in its values, at any depth of a list, a map or a path. */
  public void load(final Result row) {
    if (row.isElement()) {
      load(row.getElement().orElse(null));
      return;
    }

    for (final String name : row.getPropertyNames())
      load(row.<Object>getProperty(name));

    if (current != null) {
      final Set<Object> walked = previous;
      previous = current;
      current = walked;
      if (walked != null)
        walked.clear();
    }
  }

  private void load(final Object value) {
    if (value instanceof Document document)
      load(document);
    else if (value instanceof TraversalPath path) {
      for (final Document vertex : path.getVertices())
        load(vertex);
      for (final Document edge : path.getEdges())
        load(edge);
    } else if (value instanceof Map<?, ?> map) {
      if (isFirstSight(map))
        for (final Object element : map.values())
          load(element);
    } else if (value instanceof Collection<?> collection && !(value instanceof LongRangeList)) {
      // A lazy range holds numbers only: walking it would cost its whole length for nothing
      if (isFirstSight(collection))
        for (final Object element : collection)
          load(element);
    }
  }

  private static void load(final Document document) {
    if (document instanceof ImmutableDocument record)
      try {
        record.loadContent();
      } catch (final RecordNotFoundException | ConcurrentModificationException | DatabaseLinkException e) {
        // It cannot be read already now, as when its own branch deleted it: the row still holds it, and whoever reads its content is
        // told why, as before
      }
  }

  /** Whether {@code container} is still to be walked: the previous row did not hold it, and this one did not meet it yet. */
  private boolean isFirstSight(final Object container) {
    if (current == null)
      current = Collections.newSetFromMap(new IdentityHashMap<>());
    return current.add(container) && (previous == null || !previous.contains(container));
  }
}
