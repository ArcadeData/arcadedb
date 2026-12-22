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
package com.arcadedb.query.opencypher.paths;

import com.arcadedb.database.Database;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.Record;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.VertexType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Every node and relationship of a database at one moment, to compare the graphs two databases hold after a statement that writes
 * (#15799). Two snapshots of one database are equal when nothing changed in between, record IDs included. Two databases are compared
 * with {@link Comparison}, by content.
 *
 * @param nodes the labels and properties of each node, by record ID
 */
record GraphSnapshot(Map<String, Object> nodes, List<Relationship> relationships) {

  /** A relationship: its record ID, its type and properties, and the record IDs of its two ends. */
  record Relationship(String rid, Object content, String from, String to) {
  }

  static GraphSnapshot of(final Database database) {
    final Map<String, Object> nodes = new HashMap<>();
    final List<Relationship> relationships = new ArrayList<>();
    for (final DocumentType type : database.getSchema().getTypes()) {
      if (!(type instanceof VertexType) && !(type instanceof EdgeType))
        continue;
      for (final Iterator<Record> records = database.iterateType(type.getName(), false); records.hasNext(); ) {
        final Record record = records.next();
        if (record instanceof Vertex vertex)
          nodes.put(rid(vertex), List.of(Labels.getLabels(vertex), properties(vertex.propertiesAsMap())));
        else if (record instanceof Edge edge)
          relationships.add(new Relationship(rid(edge), List.of(edge.getTypeName(), properties(edge.propertiesAsMap())),
              rid(edge.getOut()), rid(edge.getIn())));
      }
    }
    return new GraphSnapshot(nodes, relationships);
  }

  private static Object properties(final Map<String, Object> properties) {
    return new TreeMap<>((Map<?, ?>) RowComparison.normalize(properties));
  }

  private static String rid(final Identifiable record) {
    return record.getIdentity().toString();
  }

  /**
   * The nodes of two graphs told apart by content: their labels and properties, then the relationships they hold and the nodes at the
   * other end of them, as far as that goes on telling nodes apart (colour refinement). So two nodes with the same properties are
   * still two nodes when their relationships differ. What it cannot tell apart are graphs whose nodes all have the same content and
   * the same number of relationships, such as two rings of three nodes and one of six: a fixture gives its nodes an id.
   */
  static final class Comparison {
    private final GraphSnapshot        legacy;
    private final GraphSnapshot        optimized;
    /** The number of each node, the same for nodes that cannot be told apart, in either graph. */
    private       Map<String, Integer> legacyNodes;
    private       Map<String, Integer> optimizedNodes;

    Comparison(final GraphSnapshot legacy, final GraphSnapshot optimized) {
      this.legacy = legacy;
      this.optimized = optimized;

      final Map<Object, Integer> contents = new HashMap<>();
      legacyNodes = number(legacy.nodes, contents);
      optimizedNodes = number(optimized.nodes, contents);
      int told = 0;
      for (int now = contents.size(); now > told; ) {
        told = now;
        final Map<Object, Integer> surroundings = new HashMap<>();
        legacyNodes = number(surroundings(legacy, legacyNodes), surroundings);
        optimizedNodes = number(surroundings(optimized, optimizedNodes), surroundings);
        now = surroundings.size();
      }
    }

    boolean sameGraph() {
      return RowComparison.sameMultiset(new ArrayList<>(legacyNodes.values()), new ArrayList<>(optimizedNodes.values()))
          && RowComparison.sameMultiset(relationships(legacy, legacyNodes), relationships(optimized, optimizedNodes));
    }

    /**
     * What stands for a record in the legacy graph, equal to what {@link #inOptimized} answers for the same record of the other one:
     * the number of a node, the content of a relationship and the numbers of its ends. Null for a record the graph does not hold.
     */
    Object inLegacy(final Identifiable record) {
      return in(legacy, legacyNodes, rid(record));
    }

    Object inOptimized(final Identifiable record) {
      return in(optimized, optimizedNodes, rid(record));
    }

    private static Object in(final GraphSnapshot graph, final Map<String, Integer> numbers, final String rid) {
      final Integer node = numbers.get(rid);
      if (node != null)
        return List.of("node", node);
      for (final Relationship relationship : graph.relationships)
        if (relationship.rid.equals(rid))
          return withEnds(relationship, numbers);
      return null;
    }

    /** What each graph holds and the other does not. */
    String difference() {
      final List<String> onlyLegacy = lines(legacy);
      final List<String> onlyOptimized = lines(optimized);
      for (final String line : lines(optimized))
        if (onlyLegacy.remove(line))
          onlyOptimized.remove(line);
      return onlyLegacy.isEmpty() && onlyOptimized.isEmpty() ?
          "the same nodes and relationships, between other nodes of the same content" :
          "only legacy " + onlyLegacy + ", only optimizer " + onlyOptimized;
    }

    private static Map<String, Integer> number(final Map<String, Object> nodes, final Map<Object, Integer> numbers) {
      final Map<String, Integer> numbered = new HashMap<>();
      for (final Map.Entry<String, Object> node : nodes.entrySet())
        numbered.put(node.getKey(), numbers.computeIfAbsent(node.getValue(), k -> numbers.size()));
      return numbered;
    }

    /** What tells each node apart one step further: its number so far, and how many of each relationship it holds to which node. */
    private static Map<String, Object> surroundings(final GraphSnapshot graph, final Map<String, Integer> numbers) {
      final Map<String, Map<Object, Integer>> held = new HashMap<>();
      for (final String node : graph.nodes.keySet())
        held.put(node, new HashMap<>());
      for (final Relationship relationship : graph.relationships) {
        final Map<Object, Integer> from = held.get(relationship.from);
        if (from != null)
          from.merge(List.of("out", relationship.content, numberOf(relationship.to, numbers)), 1, Integer::sum);
        final Map<Object, Integer> to = held.get(relationship.to);
        if (to != null)
          to.merge(List.of("in", relationship.content, numberOf(relationship.from, numbers)), 1, Integer::sum);
      }
      final Map<String, Object> surroundings = new HashMap<>();
      for (final Map.Entry<String, Integer> node : numbers.entrySet())
        surroundings.put(node.getKey(), List.of(node.getValue(), held.get(node.getKey())));
      return surroundings;
    }

    private static List<Object> relationships(final GraphSnapshot graph, final Map<String, Integer> numbers) {
      final List<Object> relationships = new ArrayList<>(graph.relationships.size());
      for (final Relationship relationship : graph.relationships)
        relationships.add(withEnds(relationship, numbers));
      return relationships;
    }

    private static Object withEnds(final Relationship relationship, final Map<String, Integer> numbers) {
      return List.of(relationship.content, numberOf(relationship.from, numbers), numberOf(relationship.to, numbers));
    }

    /** The number of a node, or that of no node for a relationship left without one of its ends. */
    private static int numberOf(final String node, final Map<String, Integer> numbers) {
      return numbers.getOrDefault(node, -1);
    }

    private static List<String> lines(final GraphSnapshot graph) {
      final List<String> lines = new ArrayList<>();
      for (final Object node : graph.nodes.values())
        lines.add(node.toString());
      for (final Relationship relationship : graph.relationships)
        lines.add(Objects.toString(graph.nodes.get(relationship.from)) + "-" + relationship.content + "->" + graph.nodes.get(
            relationship.to));
      return lines;
    }
  }
}
