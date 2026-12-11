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

import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.query.sql.parser.FieldMatchPathItem;
import com.arcadedb.query.sql.parser.MultiMatchPathItem;

import java.util.Collections;
import java.util.NoSuchElementException;

/**
 * Created by luigidellaquila on 17/10/16.
 */
public class OptionalMatchEdgeTraverser extends MatchEdgeTraverser {
  public static final Result EMPTY_OPTIONAL = new ResultInternal((Database) null);

  // A NESTED PATH .(...) OR A FIELD HOP .l HAS NO METHOD: ITS CANDIDATES COME FROM THE TRAVERSER MatchStep PICKS FOR IT (ISSUE #14869)
  private final MatchEdgeTraverser pathTraverser;
  private boolean emitted;

  public OptionalMatchEdgeTraverser(final Result lastUpstreamRecord, final EdgeTraversal edge) {
    super(lastUpstreamRecord, edge);
    if (item instanceof MultiMatchPathItem)
      pathTraverser = new MatchMultiEdgeTraverser(lastUpstreamRecord, edge);
    else if (item instanceof FieldMatchPathItem)
      pathTraverser = new MatchFieldTraverser(lastUpstreamRecord, edge);
    else
      pathTraverser = null;
  }

  @Override
  protected Iterable<ResultInternal> traversePatternEdge(final Identifiable startingPoint, final CommandContext iCommandContext) {
    if (pathTraverser != null)
      return pathTraverser.traversePatternEdge(startingPoint, iCommandContext);
    return super.traversePatternEdge(startingPoint, iCommandContext);
  }

  /**
   * The hop gives the row once per candidate that agrees with the other hops into the same optional node, or once with the node
   * null when none does: an optional node never removes a row (issue #14947).
   */
  @Override
  public boolean hasNext(final CommandContext context) {
    init(context);
    return downstream.hasNext() || !emitted;
  }

  @Override
  protected void init(final CommandContext context) {
    if (downstream == null) {
      final String endPointAlias = getEndpointAlias();
      final Object prevValue = sourceRecord.getProperty(endPointAlias);
      // BOUND TO null BY AN EARLIER HOP THAT FOUND NOTHING: THE NODE STAYS null, THERE IS NOTHING TO TRAVERSE
      if (isEmptyOptional(prevValue) || prevValue == null && sourceRecord.hasProperty(endPointAlias))
        downstream = Collections.emptyIterator();
      else
        super.init(context);
    }
  }

  /**
   * @return null for a candidate another hop into the same optional node disagrees with: {@link MatchStep} skips it
   */
  @Override
  public Result next(final CommandContext context) {
    init(context);
    final String endPointAlias = getEndpointAlias();
    final Object prevValue = sourceRecord.getProperty(endPointAlias);

    if (!downstream.hasNext()) {
      if (emitted)
        throw new NoSuchElementException();
      emitted = true;
      return copySourceWith(endPointAlias, null, context);
    }

    final ResultInternal next = downstream.next();
    final Document candidate = next.getElement().orElse(null);
    if (prevValue != null ? !equals(prevValue, candidate) : !reachedByOtherHops(endPointAlias, candidate, context))
      return null;

    emitted = true;
    final ResultInternal result = copySourceWith(endPointAlias, toResult(candidate), context);
    if (endpointBindsScore())
      MatchBindMatchedStep.copyScore(next, result);
    return result;
  }

  public static boolean isEmptyOptional(final Object elem) {
    if (elem == EMPTY_OPTIONAL) {
      return true;
    }
    return elem instanceof Result r && EMPTY_OPTIONAL == r.getElement().orElse(null);

  }

  private ResultInternal copySourceWith(final String endPointAlias, final Object value, final CommandContext context) {
    final ResultInternal result = new ResultInternal(context.getDatabase());
    for (final String prop : sourceRecord.getPropertyNames())
      result.setProperty(prop, sourceRecord.getProperty(prop));
    MatchBindMatchedStep.copyScore(sourceRecord, result);
    result.setProperty(endPointAlias, value);
    return result;
  }

  /**
   * Whether every other hop into this optional node whose start is already bound reaches the candidate too. The hop that binds
   * the node checks them all, so the hops after it only confirm the value it chose.
   */
  // EACH CANDIDATE WALKS EVERY OTHER HOP ONCE: A HOP WITH BOTH ENDS BOUND TAKES THE EXPAND-INTO PATH WHEN A PROVIDER EXISTS
  private boolean reachedByOtherHops(final String endPointAlias, final Document candidate, final CommandContext context) {
    ResultInternal probe = null;
    for (final PatternEdge other : edge.edge.in.in) {
      if (other == edge.edge || sourceRecord.getProperty(other.out.alias) == null)
        continue;
      if (probe == null)
        probe = copySourceWith(endPointAlias, toResult(candidate), context);
      final MatchEdgeTraverser traverser = MatchStep.traverserFor(probe, new EdgeTraversal(other, true));
      try {
        boolean reached = false;
        // null: A CANDIDATE OF THE OTHER HOP THAT IS NOT THIS ONE
        while (!reached && traverser.hasNext(context))
          reached = traverser.next(context) != null;
        if (!reached)
          return false;
      } finally {
        traverser.close();
      }
    }
    return true;
  }
}
