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
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.index.Index;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.VertexType;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * Procedure: meta.schema([config])
 * <p>
 * Returns the schema as one map, as APOC's {@code apoc.meta.schema}: one entry per label and one per relationship type,
 * keyed by its name (issue #13805).
 * <ul>
 * <li>a label: {@code type} ("node"), {@code count} (the nodes carrying the label), {@code labels} (the other labels of the
 * nodes that carry one of its unique properties, empty otherwise), {@code properties} (by property name: {@code type},
 * {@code indexed}, {@code unique}, {@code existence}) and {@code relationships} (by relationship type: {@code direction},
 * {@code count}, {@code labels} and the {@code properties} of the type). A type with relationships leaving the label is
 * described as {@code "out"}, with the labels they reach and how many leave it; one that only reaches the label as
 * {@code "in"}, with the labels they leave and how many reach it;</li>
 * <li>a relationship type: {@code type} ("relationship"), {@code count} and {@code properties} (by property name:
 * {@code type}, {@code array}, {@code existence}, {@code indexed}).</li>
 * </ul>
 * A property type is named as APOC names it ({@code STRING}, {@code INTEGER}, {@code FLOAT}, {@code BOOLEAN}, {@code LIST},
 * {@code MAP}, {@code DATE}, {@code DATE_TIME}, ...). The labels come first, then the relationship types, each sorted by name.
 * </p>
 * <p>
 * The properties are those found on a sample of the records ({@code sample} of the config, default 1000, -1 reads them
 * all), with the type of the first value found, plus those the schema declares, with the declared type. {@code existence}
 * is the declaration's MANDATORY, {@code indexed} an index of the type on the property, {@code unique} a UNIQUE index on the
 * property alone. Unlike APOC, which knows only the labels in use, a type the schema declares is described when it has no
 * record too, with a count of 0. As in APOC, the config's label and relationship type filters do not narrow the map.
 * A vertex type and an edge type cannot share a name, so the entry APOC renames on such a clash never occurs.
 * </p>
 * <p>
 * Only the types the caller may read are described, and a relationship does not name the label of an endpoint the caller
 * may not read. Cost: as {@code meta.graph}, the relationship records of every readable edge type are scanned once for the
 * counts per label; the scan stops at the command's timeout, on termination and on interrupt.
 * </p>
 * <p>
 * Example Cypher usage:
 * <pre>
 * CALL meta.schema()
 * YIELD value
 * </pre>
 * </p>
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class MetaSchema extends AbstractMetaProcedure {
  public static final String NAME = "meta.schema";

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
    return "Returns the schema as a map with one entry per label and per relationship type: counts, properties and relationships";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("value");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    final Database database = context.getDatabase();
    // APOC reads this procedure's config for the sample only: includeLabels and the like do not narrow the map
    final MetaConfig config = config(args).withoutFilters();
    final MetaLabels labels = new MetaLabels(database);
    final WorkGuard guard = newWorkGuard(context);

    final Map<String, PropertyCollector> relProperties = new TreeMap<>();
    for (final EdgeType type : labels.edgeTypes())
      relProperties.put(type.getName(), new PropertyCollector(type));
    final MetaGraphCounts counts = new MetaGraphCounts(database, labels, false, guard, config,
        (typeName, edge) -> relProperties.get(typeName).observe(edge));

    final Map<String, PropertyCollector> nodeProperties = new TreeMap<>();
    for (final String label : labels.allLabels())
      nodeProperties.put(label, new PropertyCollector(declaringType(labels, label)));
    forEachSampledNode(database, labels, config, guard,
        (label, type, record) -> nodeProperties.get(label).observeNode(record.asDocument(), label, labels.labelsOf(type)));

    // the properties of a relationship type are described once, and shared by its entry and by the labels it connects
    final Map<String, Map<String, Object>> describedRelProperties = new HashMap<>();
    for (final Map.Entry<String, PropertyCollector> relType : relProperties.entrySet())
      describedRelProperties.put(relType.getKey(), relType.getValue().describe(false));

    final Map<String, Object> schema = new LinkedHashMap<>();
    for (final Map.Entry<String, PropertyCollector> node : nodeProperties.entrySet()) {
      final String label = node.getKey();
      final Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("type", "node");
      entry.put("count", counts.labels.getOrDefault(label, 0L));
      entry.put("labels", new ArrayList<>(node.getValue().otherLabels));
      entry.put("properties", node.getValue().describe(true));
      entry.put("relationships", relationshipsOf(label, counts, describedRelProperties));
      schema.put(label, entry);
    }
    for (final String typeName : relProperties.keySet()) {
      final Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("type", "relationship");
      entry.put("count", counts.relTypes.getOrDefault(typeName, 0L));
      entry.put("properties", describedRelProperties.get(typeName));
      schema.put(typeName, entry);
    }

    final ResultInternal result = new ResultInternal();
    result.setProperty("value", schema);
    return Stream.of(result);
  }

  /**
   * The readable vertex type named as {@code label}, whose declarations (properties, indexes) are the label's; null when the
   * caller may not read it.
   */
  private static VertexType declaringType(final MetaLabels labels, final String label) {
    for (final VertexType type : labels.typesCarrying(label))
      if (type.getName().equals(label))
        return type;
    return null;
  }

  /**
   * The relationship types connected to {@code label}, by type name. One entry per type, as the map is keyed by it: a type
   * with relationships leaving the label is described by those, and one that only reaches it by the ones reaching it.
   */
  private static Map<String, Object> relationshipsOf(final String label, final MetaGraphCounts counts,
      final Map<String, Map<String, Object>> describedRelProperties) {
    final Map<String, Object> relationships = new LinkedHashMap<>();
    for (final Map.Entry<String, Map<String, Map<String, Long>>> type : counts.between.entrySet()) {
      final String typeName = type.getKey();
      final Long leaving = counts.outCounts.get(typeName).get(label);
      final Long reaching = counts.inCounts.get(typeName).get(label);
      if (leaving == null && reaching == null)
        continue;

      final List<String> otherLabels;
      if (leaving != null)
        otherLabels = new ArrayList<>(type.getValue().get(label).keySet());
      else {
        otherLabels = new ArrayList<>();
        for (final Map.Entry<String, Map<String, Long>> start : type.getValue().entrySet())
          if (start.getValue().containsKey(label))
            otherLabels.add(start.getKey());
      }

      final Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("direction", leaving != null ? "out" : "in");
      entry.put("count", leaving != null ? leaving : reaching);
      entry.put("labels", otherLabels);
      entry.put("properties", describedRelProperties.get(typeName));
      relationships.put(typeName, entry);
    }
    return relationships;
  }

  /**
   * The name APOC's {@code Types} gives the type {@link MetaPropertyProfile} names {@code profileTypeName}.
   */
  static String apocTypeName(final String profileTypeName) {
    if (profileTypeName.endsWith("Array"))
      return "LIST";
    return switch (profileTypeName) {
      case "Long" -> "INTEGER";
      case "Double", "BigDecimal" -> "FLOAT";
      case "String" -> "STRING";
      case "Boolean" -> "BOOLEAN";
      case "Date" -> "DATE";
      case "DateTime" -> "DATE_TIME";
      case "LocalDateTime" -> "LOCAL_DATE_TIME";
      case "Time" -> "TIME";
      case "LocalTime" -> "LOCAL_TIME";
      case "Duration" -> "DURATION";
      case "Point" -> "POINT";
      case "Map" -> "MAP";
      case "List" -> "LIST";
      default -> "ANY";
    };
  }

  /**
   * The properties of one label or one relationship type: those found on the records examined, with the type of the first
   * value found, and those its type declares.
   */
  private static final class PropertyCollector {
    private final DocumentType        declaring;
    private final Map<String, String> types       = new TreeMap<>();
    private final Set<String>         arrays      = new HashSet<>();
    private final Set<String>         indexed     = new HashSet<>();
    private final Set<String>         unique      = new HashSet<>();
    private final Set<String>         otherLabels = new TreeSet<>();

    /**
     * @param declaring the type whose declarations are the entry's, null when there is none the caller may read
     */
    PropertyCollector(final DocumentType declaring) {
      this.declaring = declaring;
      if (declaring == null)
        return;
      for (final TypeIndex index : declaring.getAllIndexes(true)) {
        final List<String> names;
        final boolean uniqueIndex;
        try {
          names = index.getPropertyNames();
          uniqueIndex = index.isUniqueIfPresent();
        } catch (final ArcadeDBException e) {
          // an index a concurrent DDL is creating or dropping: it has no property to report yet, or any more
          continue;
        }
        for (final String name : names)
          indexed.add(Index.basePropertyName(name));
        if (uniqueIndex && names.size() == 1)
          unique.add(Index.basePropertyName(names.get(0)));
      }
    }

    void observe(final Document record) {
      for (final String name : record.getPropertyNames()) {
        if (types.containsKey(name))
          continue;
        // a property holding null is no property in Cypher: the next record that carries a value names its type
        final Object value = record.get(name);
        if (value == null)
          continue;
        types.put(name, apocTypeName(MetaPropertyProfile.typeName(value)));
        if (value instanceof Collection<?> || value.getClass().isArray())
          arrays.add(name);
      }
    }

    /**
     * {@link #observe} for a node examined under {@code label}: when it carries a unique property of the label, its other
     * labels are the ones APOC reports as the label's {@code labels}.
     */
    void observeNode(final Document record, final String label, final List<String> nodeLabels) {
      observe(record);
      if (unique.isEmpty() || nodeLabels.size() < 2)
        return;
      for (final String name : unique)
        if (record.get(name) != null) {
          for (final String nodeLabel : nodeLabels)
            if (!nodeLabel.equals(label))
              otherLabels.add(nodeLabel);
          return;
        }
    }

    /**
     * The properties by name, sorted: as APOC describes those of a node ({@code type}, {@code indexed}, {@code unique},
     * {@code existence}) or those of a relationship ({@code type}, {@code array}, {@code existence}, {@code indexed}).
     */
    Map<String, Object> describe(final boolean node) {
      final Map<String, String> all = new TreeMap<>(types);
      final Set<String> allArrays = new HashSet<>(arrays);
      if (declaring != null)
        for (final String name : declaring.getPolymorphicPropertyNames())
          if (!all.containsKey(name)) {
            final String type = apocTypeName(MetaPropertyProfile.typeName(declaring.getPolymorphicPropertyIfExists(name).getType()));
            all.put(name, type);
            if ("LIST".equals(type))
              allArrays.add(name);
          }

      final Map<String, Object> described = new LinkedHashMap<>();
      for (final Map.Entry<String, String> property : all.entrySet()) {
        final String name = property.getKey();
        final Property declared = declaring != null ? declaring.getPolymorphicPropertyIfExists(name) : null;
        final boolean existence = declared != null && declared.isMandatory();
        final Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("type", property.getValue());
        if (node) {
          entry.put("indexed", indexed.contains(name));
          entry.put("unique", unique.contains(name));
          entry.put("existence", existence);
        } else {
          entry.put("array", allArrays.contains(name));
          entry.put("existence", existence);
          entry.put("indexed", indexed.contains(name));
        }
        described.put(name, entry);
      }
      return described;
    }
  }
}
