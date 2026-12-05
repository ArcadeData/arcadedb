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
package com.arcadedb.query.opencypher.procedures.meta;

import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.database.Record;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.VertexType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * Procedure: meta.data([config]) (APOC's {@code apoc.meta.data}), the flat description of the graph that neo4j-graphrag's
 * {@code get_structured_schema}, langchain-neo4j's {@code Neo4jGraph} and so every Text2Cypher / GraphCypherQAChain read to tell an
 * LLM which labels, relationship types and properties exist.
 * <p>
 * One row per property of a label ({@code elementType} {@code node}, {@code label} the label, {@code property} the key,
 * {@code type} one of {@code STRING INTEGER FLOAT BOOLEAN DATE DATE_TIME LOCAL_DATE_TIME TIME LOCAL_TIME DURATION POINT LIST ...}), one per
 * property of a relationship type ({@code elementType} {@code relationship}, {@code label} the type), and, for each relationship type that
 * leaves a node with a label, a row of {@code type} {@code RELATIONSHIP} under the node ({@code property} the relationship type,
 * {@code other} the labels the relationship reaches) and the mirror row under the relationship type ({@code label} the type,
 * {@code property} the start label). The columns are APOC's: {@code label property count unique index existence type array sample
 * left right other otherLabels elementType}.
 * <p>
 * For the relationship rows {@code count} is the number of examined nodes of the label that have a relationship of the type leaving
 * them, {@code array} whether some node has more than one leaving it, {@code left} the average number of such relationships leaving
 * one of them and {@code right} the average number of relationships of the type that reach one of them, both as whole numbers (the
 * integer division of the total by {@code count}), as Neo4j's APOC answers on every graph this was compared with: out degrees
 * 5, 1, 1 give {@code left} 2, in degrees 0, 0, 6 give {@code right} 2, and a node that has relationships of the type only
 * arriving is not examined for it. A property row has {@code count}, {@code left} and {@code right} 0 and {@code sample} null, as in APOC.
 * <p>
 * The nodes examined are the ones {@code config} selects as {@code meta.nodeTypeProperties} examines them: {@code sample} (default 1000,
 * -1 for every node), {@code maxRels} (relationships read per node, default 100), {@code includeLabels}, {@code excludeLabels},
 * {@code includeRels} and {@code excludeRels}. The properties a type declares are reported too, with the declared type, when no examined
 * record carries them.
 * <p>
 * Example Cypher usage:
 * <pre>
 * CALL apoc.meta.data({sample: 1000}) YIELD label, other, elementType, type, property
 * WHERE NOT type = 'RELATIONSHIP' AND elementType = 'node'
 * RETURN label, collect({property: property, type: type}) AS properties
 * </pre>
 */
public class MetaData extends AbstractMetaProcedure {
  public static final String NAME = "meta.data";

  private static final List<String> FIELDS = List.of("label", "property", "count", "unique", "index", "existence", "type", "array",
      "sample", "left", "right", "other", "otherLabels", "elementType");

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
    return "Returns the labels, relationship types and properties of the graph, one row per property and per relationship type, as APOC's meta.data";
  }

  @Override
  public List<String> getYieldFields() {
    return FIELDS;
  }

  /** What was seen of one property: its type and whether the value is a list. */
  private static final class PropertySeen {
    final String  type;
    final boolean array;

    PropertySeen(final String type, final boolean array) {
      this.type = type;
      this.array = array;
    }
  }

  /** What was seen of the relationships of one type leaving the examined nodes of one label. */
  private static final class RelSeen {
    final Set<String> endLabels = new TreeSet<>();
    long    nodesWithOut;
    long    totalOut;
    long    totalIn;
    boolean array;
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final Database database = context.getDatabase();
    final MetaConfig config = config(args);
    final WorkGuard guard = newWorkGuard(context);
    final MetaLabels labels = new MetaLabels(database);

    final List<Result> rows = new ArrayList<>();
    // relationship type -> properties seen on the relationships examined
    final Map<String, Map<String, PropertySeen>> relProperties = new TreeMap<>();
    // relationship type -> start label -> what was seen
    final Map<String, Map<String, RelSeen>> rels = new TreeMap<>();

    for (final String label : labels.allLabels()) {
      if (!config.acceptsLabel(label))
        continue;
      guard.check();

      final Map<String, PropertySeen> seen = new LinkedHashMap<>();
      final Map<String, RelSeen> relsOfLabel = new TreeMap<>();
      final List<VertexType> types = labels.typesCarrying(label);

      long count = 0L;
      for (final VertexType type : types)
        count += database.countType(type.getName(), false);
      final long skip = config.skipFor(count);
      long index = 0L;
      for (final VertexType type : types) {
        for (final String name : type.getPolymorphicPropertyNames())
          seen.putIfAbsent(name, declared(type.getPolymorphicPropertyIfExists(name)));
        final Iterator<Record> records = database.iterateType(type.getName(), false);
        while (records.hasNext()) {
          guard.checkPeriodically((int) index);
          final Record record = records.next();
          if (index++ % skip != 0L)
            continue;
          final Vertex vertex = record.asVertex();
          observeProperties(vertex, seen);
          observeRelationships(vertex, labels, config, guard, relsOfLabel, relProperties);
        }
      }

      for (final Map.Entry<String, PropertySeen> property : seen.entrySet())
        rows.add(row(label, property.getKey(), property.getValue().type, property.getValue().array, "node",
            flags(types, property.getKey()), 0L, 0L, 0L, List.of()));

      for (final Map.Entry<String, RelSeen> rel : relsOfLabel.entrySet()) {
        // a type that only reaches nodes of the label has no row under it, as in APOC
        if (rel.getValue().nodesWithOut == 0L)
          continue;
        rows.add(relationshipRow(label, rel.getKey(), rel.getValue(), "node"));
        rels.computeIfAbsent(rel.getKey(), k -> new TreeMap<>()).put(label, rel.getValue());
      }
    }

    // the mirror rows and the properties of each relationship type
    for (final Map.Entry<String, Map<String, RelSeen>> rel : rels.entrySet()) {
      final String type = rel.getKey();
      if (!config.acceptsRelType(type))
        continue;
      for (final Map.Entry<String, RelSeen> start : rel.getValue().entrySet())
        rows.add(relationshipRow(type, start.getKey(), start.getValue(), "relationship"));
    }
    for (final EdgeType edgeType : labels.edgeTypes()) {
      if (!config.acceptsRelType(edgeType.getName()) || !rels.containsKey(edgeType.getName()))
        continue;
      final Map<String, PropertySeen> seen = relProperties.computeIfAbsent(edgeType.getName(), k -> new LinkedHashMap<>());
      for (final String name : edgeType.getPolymorphicPropertyNames())
        seen.putIfAbsent(name, declared(edgeType.getPolymorphicPropertyIfExists(name)));
    }
    for (final Map.Entry<String, Map<String, PropertySeen>> rel : relProperties.entrySet())
      if (config.acceptsRelType(rel.getKey()))
        for (final Map.Entry<String, PropertySeen> property : rel.getValue().entrySet())
          rows.add(row(rel.getKey(), property.getKey(), property.getValue().type, property.getValue().array, "relationship",
              new boolean[] { false, false, false }, 0L, 0L, 0L, List.of()));

    return rows.stream();
  }

  private static void observeProperties(final Document document, final Map<String, PropertySeen> seen) {
    for (final String name : document.getPropertyNames()) {
      final Object value = document.get(name);
      if (value == null)
        continue;
      // the first value seen names the type, as the first value read does for APOC
      final PropertySeen known = seen.get(name);
      if (known == null || known.type == null)
        seen.put(name, observed(value));
    }
  }

  /**
   * Reads at most {@code maxRels} of the relationships leaving {@code vertex} into {@code relsOfLabel}
   * (per type) and the properties of those that have a record into {@code relProperties}.
   */
  private static void observeRelationships(final Vertex vertex, final MetaLabels labels, final MetaConfig config,
      final WorkGuard guard, final Map<String, RelSeen> relsOfLabel, final Map<String, Map<String, PropertySeen>> relProperties) {
    final long maxRels = config.maxRels();
    final Map<String, Long> out = new HashMap<>();
    final Map<String, Set<String>> ends = new HashMap<>();
    long read = 0L;
    for (final Edge edge : vertex.getEdges(Vertex.DIRECTION.OUT)) {
      if (read++ >= maxRels)
        break;
      guard.checkPeriodically((int) read);
      final String type = edge.getTypeName();
      if (!config.acceptsRelType(type) || !labels.isReadableEdgeType(type))
        continue;
      out.merge(type, 1L, Long::sum);
      ends.computeIfAbsent(type, k -> new TreeSet<>()).addAll(labels.labelsOf(edge.getIn()));
      if (edge.getIdentity() != null && edge.getIdentity().getPosition() >= 0L)
        observeProperties(edge, relProperties.computeIfAbsent(type, k -> new LinkedHashMap<>()));
    }
    for (final Map.Entry<String, Long> entry : out.entrySet()) {
      final RelSeen seen = relsOfLabel.computeIfAbsent(entry.getKey(), k -> new RelSeen());
      ++seen.nodesWithOut;
      seen.totalOut += entry.getValue();
      seen.totalIn += vertex.countEdges(Vertex.DIRECTION.IN, entry.getKey());
      seen.array |= entry.getValue() > 1L;
      seen.endLabels.addAll(ends.get(entry.getKey()));
    }
  }

  private ResultInternal relationshipRow(final String label, final String property, final RelSeen seen, final String elementType) {
    return row(label, property, "RELATIONSHIP", seen.array, elementType, new boolean[] { false, false, false },
        seen.nodesWithOut, seen.totalOut / seen.nodesWithOut, seen.totalIn / seen.nodesWithOut, new ArrayList<>(seen.endLabels));
  }

  private static ResultInternal row(final String label, final String property, final String type, final boolean array,
      final String elementType, final boolean[] flags, final long count, final long left, final long right,
      final List<String> other) {
    final ResultInternal row = new ResultInternal();
    row.setProperty("label", label);
    row.setProperty("property", property);
    row.setProperty("count", count);
    row.setProperty("unique", flags[0]);
    row.setProperty("index", flags[1]);
    row.setProperty("existence", flags[2]);
    row.setProperty("type", type);
    row.setProperty("array", array);
    row.setProperty("sample", null);
    row.setProperty("left", left);
    row.setProperty("right", right);
    row.setProperty("other", other);
    row.setProperty("otherLabels", List.of());
    row.setProperty("elementType", elementType);
    return row;
  }

  /** {@code [unique, index, existence]} of the property under the types that carry the label. */
  private static boolean[] flags(final List<VertexType> types, final String property) {
    boolean unique = false;
    boolean index = false;
    boolean existence = false;
    for (final VertexType type : types) {
      final Property declared = type.getPolymorphicPropertyIfExists(property);
      if (declared != null)
        existence |= declared.isMandatory() || declared.isNotNull();
      for (final TypeIndex typeIndex : type.getAllIndexes(true)) {
        final List<String> names = typeIndex.getPropertyNames();
        if (names.size() == 1 && names.getFirst().equals(property)) {
          index = true;
          unique |= typeIndex.isUnique();
        }
      }
    }
    return new boolean[] { unique, index, existence };
  }

  private static PropertySeen declared(final Property property) {
    if (property == null)
      return new PropertySeen(null, false);
    final String name = MetaPropertyProfile.typeName(property.getType());
    return new PropertySeen(apocType(name), isArray(name));
  }

  private static PropertySeen observed(final Object value) {
    final String name = MetaPropertyProfile.typeName(value);
    return new PropertySeen(apocType(name), isArray(name));
  }

  private static boolean isArray(final String name) {
    return name.endsWith("Array") || name.equals("List");
  }

  /** The type name APOC's meta.data uses for a type {@link MetaPropertyProfile} names the way {@code meta.nodeTypeProperties} does. */
  private static String apocType(final String name) {
    if (isArray(name))
      return "LIST";
    return switch (name) {
      case "Long" -> "INTEGER";
      case "Double" -> "FLOAT";
      case "String" -> "STRING";
      case "Boolean" -> "BOOLEAN";
      case "Date" -> "DATE";
      case "DateTime" -> "DATE_TIME";
      case "LocalDateTime" -> "LOCAL_DATE_TIME";
      case "LocalTime" -> "LOCAL_TIME";
      case "Time" -> "TIME";
      case "Duration" -> "DURATION";
      case "Point" -> "POINT";
      case "Map" -> "MAP";
      default -> name.toUpperCase(java.util.Locale.ROOT);
    };
  }
}
