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
package com.arcadedb.function.label;

import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VirtualEdge;
import com.arcadedb.graph.VirtualVertex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.List;

/**
 * label.exists(node, label) - Whether a node has the label or a relationship has the type, false for null or anything else; a null label is
 * refused, as APOC does.
 */
public class LabelExists implements StatelessFunction {
  @Override
  public String getName() {
    return "label.exists";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public String getDescription() {
    return "Check whether a node has the label, or a relationship the type";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    if (args[1] == null)
      throw new InvalidArgumentException("label.exists() does not take a null label");
    final List<String> label = List.of(args[1].toString());
    // a virtual node or relationship (create.vNode, create.vRelationship) has no schema type: its labels, or its type name, are its own
    if (args[0] instanceof VirtualVertex virtual)
      return virtual.getLabels().contains(label.getFirst());
    if (args[0] instanceof VirtualEdge virtual)
      return label.getFirst().equals(virtual.getTypeName());
    if (args[0] instanceof Vertex vertex)
      return Labels.matches(vertex, label, false);
    if (args[0] instanceof Edge edge)
      return Labels.matches(edge.getType(), label, false);
    return false;
  }
}
