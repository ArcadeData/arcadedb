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
package com.arcadedb.query.opencypher.procedures.create;

import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.executor.CypherValues;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Procedure: create.relationship(from, relType, props, to) (issue #13995)
 */
public class CreateRelationship extends AbstractCreateProcedure {
  public static final String NAME = "create.relationship";

  public CreateRelationship() {
    super(NAME, 4, 4, "Creates a relationship of the given type and properties between two nodes", "rel");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final Database database = context.getDatabase();
    final String type = string(args[1], "relType");
    final List<Document> from = targets(args[0], database, false);
    final List<Document> to = targets(args[3], database, false);
    if (from.size() != 1 || to.size() != 1)
      throw new CommandSemanticException(NAME + "(): from and to must each be one node");
    Labels.requireUsableRelationshipTypeName(type);
    if (!database.getSchema().existsType(type))
      database.getSchema().getOrCreateEdgeType(type);
    final List<Object> properties = new ArrayList<>();
    for (final Map.Entry<String, Object> entry : map(args[2], "props").entrySet()) {
      final Object value = CypherValues.coerceAndValidatePropertyValue(entry.getValue(), entry.getKey(), null);
      if (value != null) {
        properties.add(entry.getKey());
        properties.add(value);
      }
    }
    final MutableEdge edge = properties.isEmpty() ?
        ((Vertex) from.getFirst()).newEdge(type, (Vertex) to.getFirst()) :
        ((Vertex) from.getFirst()).newEdge(type, (Vertex) to.getFirst(), properties.toArray());
    context.getStatistics().incRelationshipsCreated();
    context.getStatistics().addPropertiesSet(properties.size() / 2);
    return rows("rel", List.of(edge));
  }
}
