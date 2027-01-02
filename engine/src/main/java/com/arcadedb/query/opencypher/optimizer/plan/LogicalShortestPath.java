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
package com.arcadedb.query.opencypher.optimizer.plan;

import com.arcadedb.query.opencypher.ast.ShortestPathPattern;
import com.arcadedb.query.opencypher.planner.ShortestPathOrder;

import java.util.Set;

/**
 * A {@code shortestPath()} or {@code allShortestPaths()} pattern (#15593). Its two ends are nodes of the plan like any other, which other
 * parts of the pattern find: it joins nothing and finds no node, its search runs between two nodes the rows hold.
 *
 * @param pattern        the pattern as it is written
 * @param sourceVariable the plan variable of its left end, where the search starts
 * @param targetVariable the plan variable of its right end
 * @param pathVariable   the name of its path, null when it has none or nothing reads it
 * @param clauseIndex    its clause among the MATCH clauses of the plan
 */
public record LogicalShortestPath(ShortestPathPattern pattern, String sourceVariable, String targetVariable, String pathVariable,
                                  int clauseIndex) {
  /** The names its search binds. */
  public Set<String> boundNames() {
    return ShortestPathOrder.namesOf(pattern);
  }
}
