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
package com.arcadedb.query.opencypher.procedures.schema;

import com.arcadedb.database.Database;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityHelper;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Procedure: schema.nodes([config]) (APOC's {@code apoc.schema.nodes}): one row per index of a node label (and one more of type
 * {@code UNIQUENESS} for each unique one), with the columns {@code name label properties status type failure userDescription size
 * valuesSelectivity}, as neo4j-graphrag's {@code get_structured_schema} reads them to decide which properties it may list the
 * distinct values of.
 * <p>
 * {@code name} is {@code :Label(prop1,prop2)} as in APOC, {@code type} the Neo4j index type ({@code RANGE}, {@code FULLTEXT},
 * {@code VECTOR}, ...), {@code size} the number of entries the index holds and {@code valuesSelectivity} the share of its entries that
 * are distinct (1.0 for an index that is empty or whose keys are all different). Computing the share reads every key of an index of
 * a few thousand entries at most: a larger one answers 1.0 rather than walking it.
 * <p>
 * The optional {@code config} map takes APOC's {@code labels} and {@code excludeLabels} lists.
 */
public class SchemaNodes implements CypherProcedure {
  public static final String NAME = "schema.nodes";

  /** An index with more entries than this is not walked to count its distinct keys. */
  private static final long SELECTIVITY_ENTRY_LIMIT = 10_000L;

  private static final List<String> FIELDS = List.of("name", "label", "properties", "status", "type", "failure", "userDescription",
      "size", "valuesSelectivity");

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public int getMinArgs() {
    return 0;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public String getDescription() {
    return "Lists the indexes and constraints of the node labels, as APOC's schema.nodes";
  }

  @Override
  public List<String> getYieldFields() {
    return FIELDS;
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final Database database = context.getDatabase();
    final Map<String, Object> config = optionalMapArg(args, 0, "config");
    final Set<String> include = names(config.get("labels"));
    final Set<String> exclude = names(config.get("excludeLabels"));

    final List<Result> rows = new ArrayList<>();
    final Set<String> visited = new HashSet<>();
    final List<DocumentType> types = new ArrayList<>(SecurityHelper.readableTypes((com.arcadedb.database.DatabaseInternal) database));
    types.sort(Comparator.comparing(DocumentType::getName));
    for (final DocumentType type : types) {
      if (!(type instanceof VertexType))
        continue;
      final String label = type.getName();
      if ((!include.isEmpty() && !include.contains(label)) || exclude.contains(label))
        continue;
      for (final TypeIndex index : type.getAllIndexes(false)) {
        if (!visited.add(index.getName()))
          continue;
        final List<String> properties = new ArrayList<>(index.getPropertyNames());
        final String name = ":" + label + "(" + String.join(",", properties) + ")";
        final String indexType = indexType(index.getType());
        final long size = index.countEntries();
        rows.add(row(name, label, properties, "ONLINE", indexType, "NO FAILURE", "Index( name='" + index.getName() + "', type='"
            + indexType + "', schema=(:" + label + " {" + String.join(", ", properties) + "}) )", size, selectivity(index, size)));
        if (index.isUnique())
          rows.add(row(name, label, properties, "", "UNIQUENESS", "NO FAILURE", "Constraint( name='" + index.getName()
              + "', type='UNIQUENESS', schema=(:" + label + " {" + String.join(", ", properties) + "}) )", 0L, 0.0d));
      }
    }
    return rows.stream();
  }

  private static ResultInternal row(final String name, final String label, final List<String> properties, final String status,
      final String type, final String failure, final String userDescription, final long size, final double valuesSelectivity) {
    final ResultInternal row = new ResultInternal();
    row.setProperty("name", name);
    row.setProperty("label", label);
    row.setProperty("properties", properties);
    row.setProperty("status", status);
    row.setProperty("type", type);
    row.setProperty("failure", failure);
    row.setProperty("userDescription", userDescription);
    row.setProperty("size", size);
    row.setProperty("valuesSelectivity", valuesSelectivity);
    return row;
  }

  /** The share of the entries of {@code index} that are distinct keys, 1.0 for an empty index or one too large to walk. */
  private static double selectivity(final TypeIndex index, final long size) {
    if (size == 0L || size > SELECTIVITY_ENTRY_LIMIT || index.getType() != Schema.INDEX_TYPE.LSM_TREE)
      return 1.0d;
    if (index.isUnique())
      return 1.0d;
    final Set<List<Object>> distinct = new HashSet<>();
    final var cursor = index.iterator(true);
    while (cursor.hasNext()) {
      cursor.next();
      final Object[] keys = cursor.getKeys();
      distinct.add(keys == null ? List.of() : List.of(keys));
    }
    return Math.min(1.0d, (double) distinct.size() / (double) size);
  }

  private static String indexType(final Schema.INDEX_TYPE type) {
    return switch (type) {
      case LSM_TREE -> "RANGE";
      case HASH -> "HASH";
      case FULL_TEXT -> "FULLTEXT";
      case LSM_VECTOR -> "VECTOR";
      case LSM_SPARSE_VECTOR -> "SPARSE_VECTOR";
      case GEOSPATIAL -> "POINT";
      default -> type.name();
    };
  }

  private static Set<String> names(final Object value) {
    final Set<String> names = new HashSet<>();
    if (value instanceof Collection<?> collection)
      for (final Object item : collection)
        if (item != null)
          names.add(item.toString());
    return names;
  }
}
