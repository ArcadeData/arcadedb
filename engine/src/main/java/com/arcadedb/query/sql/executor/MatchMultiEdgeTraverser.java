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
import com.arcadedb.query.sql.parser.MatchPathItem;
import com.arcadedb.query.sql.parser.MultiMatchPathItem;

import java.util.*;

/**
 * Created by luigidellaquila on 14/10/16.
 */
public class MatchMultiEdgeTraverser extends MatchEdgeTraverser {
  public MatchMultiEdgeTraverser(final Result lastUpstreamRecord, final EdgeTraversal edge) {
    super(lastUpstreamRecord, edge);
  }

  /**
   * Walks the items of the nested path one after the other, each from every vertex the previous one reached. Every item is
   * walked as the flat form walks it, by {@link #executeTraversal}, so its {@code where:}, {@code type:}, {@code bucket:},
   * {@code rid:}, {@code while:} and {@code maxDepth:} are applied, reading {@code $matched} from this hop's partial match
   * (issue #14861).
   */
  protected Iterable<ResultInternal> traversePatternEdge(final Identifiable startingPoint, final CommandContext iCommandContext) {
    final MultiMatchPathItem item = (MultiMatchPathItem) this.item;
    List<ResultInternal> result = new ArrayList<>();

    List<Object> nextStep = new ArrayList<>();
    nextStep.add(startingPoint);

    OperationHeapLimit pathsLimit = null;
    final List<MatchPathItem> subItems = item.getItems();
    // ONLY THE ROWS OF THE LAST SUB-ITEM REACH next(), WHICH READS THEIR $matchPath AND $depth FOR THE pathAlias AND THE
    // depthAlias OF THE MULTI-HOP ITEM. A MULTI-HOP ITEM WITH ITS OWN while/maxDepth REPORTS THE PATH AND THE DEPTH OF ITS OWN WALK
    // INSTEAD, SO NO SUB-ITEM ROW IS READ (ISSUES #14294, #13766)
    final boolean readsLastPath = declaresPathAlias(item) && !isRecursive(item);
    final boolean readsLastDepth = declaresDepthAlias(item) && !isRecursive(item);
    for (int i = 0; i < subItems.size(); i++) {
      final MatchPathItem sub = subItems.get(i);
      final boolean recursive = isRecursive(sub);
      final boolean last = i == subItems.size() - 1;
      // THE NEXT SUB-ITEM STARTS FROM EVERY PATH, SO THEY ARE COLLECTED: A WHILE WALK CAN MEET EXPONENTIALLY MANY, SO
      // THE LIST IS HELD UNDER THE ELEMENT CAP RATHER THAN UNTIL THE HEAP IS GONE (ISSUE #11501). ITS BYTES ARE NOT CHARGED
      // TO THE QUERY BUDGET: THE LIST IS HANDED TO THE CALLER AS THIS HOP'S RESULT, WHICH HAS NO POINT AT WHICH TO RELEASE THEM
      if (recursive && pathsLimit == null)
        pathsLimit = OperationHeapLimit.of(iCommandContext, "paths", "MATCH while/maxDepth traversal");

      final MatchEdgeTraverser subtraverser = new MatchEdgeTraverser(sourceRecord, sub, readsLastPath && last,
          readsLastDepth && last);
      final List<ResultInternal> rightSide = new ArrayList<>();
      for (final Object o : nextStep) {
        final Identifiable current = o instanceof Result r ? r.getElement().orElse(null) : (Identifiable) o;
        for (final ResultInternal x : subtraverser.executeTraversal(iCommandContext, sub, current, 0, null)) {
          rightSide.add(x);
          if (recursive)
            pathsLimit.check(rightSide.size());
        }
      }
      nextStep = (List) rightSide;
      result = rightSide;
    }
    return result;
  }
}
