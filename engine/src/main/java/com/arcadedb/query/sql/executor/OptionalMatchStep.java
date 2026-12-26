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

/**
 * Created by luigidellaquila on 17/10/16.
 */
public class OptionalMatchStep extends MatchStep {
  /** The other hops into the same optional node, the same for every row (issues #14947, #15446). */
  private final EdgeTraversal[] otherHops;
  /** The hops from the same optional node to itself. */
  private final EdgeTraversal[] loops;

  /**
   * @param edge      a hop the plan walks to bind an optional node, forward or backwards
   * @param otherHops the other hops the plan walks to bind the same node from another node
   * @param loops     the hops from the same node to itself
   */
  public OptionalMatchStep(final CommandContext context, final EdgeTraversal edge, final EdgeTraversal[] otherHops,
      final EdgeTraversal[] loops) {
    super(context, edge);
    this.otherHops = otherHops;
    this.loops = loops;
  }

  @Override
  protected MatchEdgeTraverser createTraverser(final Result lastUpstreamRecord) {
    return new OptionalMatchEdgeTraverser(lastUpstreamRecord, edge, otherHops, loops);
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    final StringBuilder result = new StringBuilder();
    result.append(spaces);
    result.append("+ OPTIONAL MATCH ");
    if (edge.out) {
      result.append(" ---->\n");
    } else {
      result.append("     <----\n");
    }
    result.append(spaces);
    result.append("  ");
    result.append("{").append(edge.edge.out.alias).append("}");
    edge.edge.item.traversalToString(null, result);
    result.append("{").append(edge.edge.in.alias).append("}");
    return result.toString();
  }
}
