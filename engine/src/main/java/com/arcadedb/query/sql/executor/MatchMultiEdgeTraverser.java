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

import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.query.sql.parser.MatchPathItem;
import com.arcadedb.query.sql.parser.MatchPathItemFirst;
import com.arcadedb.query.sql.parser.MethodCall;
import com.arcadedb.query.sql.parser.MultiMatchPathItem;
import com.arcadedb.query.sql.parser.WhereClause;

import java.util.*;

/**
 * Created by luigidellaquila on 14/10/16.
 */
public class MatchMultiEdgeTraverser extends MatchEdgeTraverser {
  public MatchMultiEdgeTraverser(final Result lastUpstreamRecord, final EdgeTraversal edge) {
    super(lastUpstreamRecord, edge);
  }

  protected Iterable<ResultInternal> traversePatternEdge(final Identifiable startingPoint, final CommandContext iCommandContext) {

    final Iterable possibleResults = null;
    //    if (this.edge.edge.item.getFilter() != null) {
    //      String alias = this.edge.edge.item.getFilter().getAlias();
    //      Object matchedNodes = iCommandContext.getVariable(MatchPrefetchStep.PREFETCHED_MATCH_ALIAS_PREFIX + alias);
    //      if (matchedNodes != null) {
    //        if (matchedNodes instanceof Iterable) {
    //          possibleResults = (Iterable) matchedNodes;
    //        } else {
    //          possibleResults = Collections.singleton(matchedNodes);
    //        }
    //      }
    //    }

    final MultiMatchPathItem item = (MultiMatchPathItem) this.item;
    List<ResultInternal> result = new ArrayList<>();

    List<Object> nextStep = new ArrayList<>();
    nextStep.add(startingPoint);

    OperationHeapLimit pathsLimit = null;
    final Object oldCurrent = iCommandContext.getVariable("current");
    final List<MatchPathItem> subItems = item.getItems();
    // ONLY THE ROWS OF THE LAST SUB-ITEM REACH next(), WHICH READS THEIR $matchPath FOR THE pathAlias OF THE MULTI-HOP ITEM
    final boolean pathAliasDeclared = declaresPathAlias(item);
    for (int s = 0; s < subItems.size(); s++) {
      final MatchPathItem sub = subItems.get(s);
      final boolean collectsPath = pathAliasDeclared && s == subItems.size() - 1;
      final List<ResultInternal> rightSide = new ArrayList<>();
      for (final Object o : nextStep) {
        final WhereClause whileCond = sub.getFilter() == null ? null : sub.getFilter().getWhileCondition();

        MethodCall method = sub.getMethod();
        if (sub instanceof MatchPathItemFirst first) {
          method = first.getFunction().toMethod();
        }

        if (whileCond != null) {
          Object current = o;
          if (current instanceof Result result1) {
            current = result1.getElement().orElse(null);
          }
          final MatchEdgeTraverser subtraverser = new MatchEdgeTraverser(null, sub, collectsPath);
          // THE NEXT SUB-ITEM STARTS FROM EVERY PATH, SO THEY ARE COLLECTED: A WHILE WALK CAN MEET EXPONENTIALLY MANY, SO
          // THE LIST IS HELD UNDER THE ELEMENT CAP RATHER THAN UNTIL THE HEAP IS GONE (ISSUE #11501). ITS BYTES ARE NOT CHARGED
          // TO THE QUERY BUDGET: THE LIST IS HANDED TO THE CALLER AS THIS HOP'S RESULT, WHICH HAS NO POINT AT WHICH TO RELEASE THEM
          if (pathsLimit == null)
            pathsLimit = OperationHeapLimit.of(iCommandContext, "paths", "MATCH while/maxDepth traversal");
          for (final ResultInternal x : subtraverser.executeTraversal(iCommandContext, sub, (Identifiable) current, 0, null)) {
            rightSide.add(x);
            pathsLimit.check(rightSide.size());
          }

        } else {
          iCommandContext.setVariable("current", o);
          final MethodCall walk = method;
          final Object nextSteps = IncomingEdgeLookup.walkingPattern(() -> walk.execute(o, possibleResults, iCommandContext));
          if (nextSteps instanceof Collection collection) {
            collection.stream().map(x -> toOResultInternal(x)).filter(Objects::nonNull).forEach(i -> rightSide.add((ResultInternal) i));
          } else if (nextSteps instanceof Document document) {
            rightSide.add(new ResultInternal(document));
          } else if (nextSteps instanceof ResultInternal internal) {
            rightSide.add(internal);
          } else if (nextSteps instanceof Iterable iterable) {
            for (final Object step : iterable) {
              final ResultInternal converted = toOResultInternal(step);
              if (converted != null) {
                rightSide.add(converted);
              }
            }
          } else if (nextSteps instanceof Iterator iterator) {
            while (iterator.hasNext()) {
              final ResultInternal converted = toOResultInternal(iterator.next());
              if (converted != null) {
                rightSide.add(converted);
              }
            }
          }
        }
      }
      nextStep = (List) rightSide;
      result = rightSide;
    }

    iCommandContext.setVariable("current", oldCurrent);
    //    return (qR instanceof Iterable) ? (Iterable) qR : Collections.singleton((PIdentifiable) qR);
    return result;
  }

  private ResultInternal toOResultInternal(final Object x) {
    if (x instanceof ResultInternal internal) {
      return internal;
    }
    if (x instanceof Document document) {
      return new ResultInternal(document);
    }
    throw new CommandExecutionException("Cannot execute traversal on " + x);
  }
}
