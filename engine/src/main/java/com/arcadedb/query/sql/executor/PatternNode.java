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

import com.arcadedb.query.sql.parser.MatchPathItem;

import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Created by luigidellaquila on 28/07/15.
 */
public class PatternNode {
  public       String           alias;
  public final Set<PatternEdge> out             = new LinkedHashSet<>();
  public final Set<PatternEdge> in              = new LinkedHashSet<>();
  public       int              centrality      = 0;
  public       boolean          optional        = false;
  // whether the rows keep the $score this node's where: is matched with: true for one node at most (issue #14935)
  public       boolean          bindsScore      = false;
  // whether the rows keep the $similarity this node's where: is matched with: true for one node at most (issue #15398)
  public       boolean          bindsSimilarity = false;

  /** Whether the rows keep a variable this node's {@code where:} is matched with, {@code $score} or {@code $similarity}. */
  public boolean bindsScoring() {
    return bindsScore || bindsSimilarity;
  }

  public int addEdge(final MatchPathItem item, final PatternNode to) {
    final PatternEdge edge = new PatternEdge();
    edge.item = item;
    edge.out = this;
    edge.in = to;
    this.out.add(edge);
    to.in.add(edge);
    return 1;
  }

  public boolean isOptionalNode() {
    return optional;
  }
}
