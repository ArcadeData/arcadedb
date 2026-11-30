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
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.executor.CypherValues;
import com.arcadedb.query.opencypher.executor.RowAliases;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Base of the {@code apoc.create.*} write procedures (issue #13995): the arguments they share, and the rows they answer. A procedure of this
 * family mutates before it returns its stream, as a write procedure has to.
 */
abstract class AbstractCreateProcedure implements CypherProcedure {
  private final String       name;
  private final int          minArgs;
  private final int          maxArgs;
  private final String       description;
  private final List<String> yieldFields;

  AbstractCreateProcedure(final String name, final int minArgs, final int maxArgs, final String description, final String yieldField) {
    this.name = name;
    this.minArgs = minArgs;
    this.maxArgs = maxArgs;
    this.description = description;
    this.yieldFields = List.of(yieldField);
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public int getMinArgs() {
    return minArgs;
  }

  @Override
  public int getMaxArgs() {
    return maxArgs;
  }

  @Override
  public String getDescription() {
    return description;
  }

  @Override
  public List<String> getYieldFields() {
    return yieldFields;
  }

  @Override
  public boolean isWriteProcedure() {
    return true;
  }

  /** The vertices (or, for the Rel procedures, the edges) an argument names: one, a list of them, a record id or a list of ids; a null argument is refused, as APOC does. */
  List<Document> targets(final Object argument, final Database database, final boolean edges) {
    final List<Document> targets = new ArrayList<>();
    if (argument == null)
      throw new CommandSemanticException(name + "(): " + (edges ? "the relationships" : "the nodes") + " argument is null");
    if (argument instanceof Collection<?> collection)
      for (final Object item : collection)
        addTarget(targets, item, database, edges);
    else
      addTarget(targets, argument, database, edges);
    return targets;
  }

  private void addTarget(final List<Document> targets, final Object item, final Database database, final boolean edges) {
    if (item == null)
      return;
    Object resolved = item;
    if (resolved instanceof String text && text.startsWith("#"))
      resolved = new RID(text);
    if (resolved instanceof Identifiable identifiable && !(resolved instanceof Document))
      resolved = database.lookupByRID(identifiable.getIdentity(), true);
    if (edges ? !(resolved instanceof Edge) : !(resolved instanceof Vertex))
      throw new CommandSemanticException(name + "(): expected " + (edges ? "a relationship" : "a node") + ", got " + (resolved instanceof Document ? ((Document) resolved).getTypeName() + " record" : resolved.getClass().getSimpleName()));
    targets.add((Document) resolved);
  }

  List<String> strings(final Object argument, final String what) {
    if (argument == null)
      return List.of();
    if (!(argument instanceof Collection<?> collection))
      throw new CommandSemanticException(name + "(): " + what + " must be a list of strings, got " + argument.getClass().getSimpleName());
    final List<String> result = new ArrayList<>();
    for (final Object item : collection)
      if (item != null)
        result.add(string(item, what));
    return result;
  }

  String string(final Object value, final String what) {
    if (!(value instanceof String text))
      throw new CommandSemanticException(name + "(): " + what + " must be a string, got " + (value == null ? "null" : value.getClass().getSimpleName()));
    return text;
  }

  @SuppressWarnings("unchecked")
  Map<String, Object> map(final Object argument, final String what) {
    if (argument == null)
      return Map.of();
    if (!(argument instanceof Map<?, ?> map))
      throw new CommandSemanticException(name + "(): " + what + " must be a map, got " + argument.getClass().getSimpleName());
    return (Map<String, Object>) map;
  }

  /** Writes the properties (a null value removes it) to {@code document}, which the row follows to its new copy; the written copy. */
  Document write(final Document document, final Map<String, Object> properties, final List<String> removed, final Result row) {
    final MutableDocument mutable = document.modify();
    // the stale-read mark stays: a value of the call may have been computed from the record read (apoc.create.setProperty(n, 'k', n.k + 1)), and a
    // record a concurrent commit changed since is refused at save rather than overwritten (#8610)
    for (final Map.Entry<String, Object> entry : properties.entrySet()) {
      final Object value = CypherValues.coerceAndValidatePropertyValue(entry.getValue(), entry.getKey(), null);
      if (value == null)
        mutable.remove(entry.getKey());
      else
        mutable.set(entry.getKey(), value);
    }
    for (final String key : removed)
      mutable.remove(key);
    mutable.save();
    if (row != null && mutable != document)
      RowAliases.propagateUpdate(row, document, mutable);
    return mutable;
  }

  /** A vertex of the composite type of {@code labels} (the unlabelled type for none) with the properties, a null value not stored; null when a listener vetoed the creation. */
  MutableVertex createNode(final Database database, final List<String> labels, final Map<String, Object> properties,
      final CommandContext context) {
    final String typeName = labels.isEmpty() ?
        Labels.NO_LABEL_TYPE :
        Labels.ensureCompositeType(database.getSchema(), labels);
    if (labels.isEmpty())
      database.getSchema().getOrCreateVertexType(typeName);
    final MutableVertex vertex = database.newVertex(typeName);
    int set = 0;
    for (final Map.Entry<String, Object> entry : properties.entrySet()) {
      final Object value = CypherValues.coerceAndValidatePropertyValue(entry.getValue(), entry.getKey(), null);
      if (value != null) {
        vertex.set(entry.getKey(), value);
        set++;
      }
    }
    // a before-create listener may veto the creation: nothing was created, nothing is counted or answered
    if (!vertex.saveReportingVeto())
      return null;
    context.getStatistics().incNodesCreated();
    context.getStatistics().addPropertiesSet(set);
    return vertex;
  }

  static Stream<Result> rows(final String column, final List<?> values) {
    final List<Result> rows = new ArrayList<>(values.size());
    for (final Object value : values) {
      final ResultInternal row = new ResultInternal();
      row.setProperty(column, value);
      rows.add(row);
    }
    return rows.stream();
  }
}
