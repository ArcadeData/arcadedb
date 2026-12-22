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
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.Record;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.VertexType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/**
 * Every node and relationship of a database at one moment, to compare the graphs two databases hold after a statement that writes
 * (#15799). Two snapshots of one database are equal when nothing changed in between, record IDs included. Two databases are compared
 * with {@link Comparison}, by content. A
 * number compares by value, whatever the numeric type it is stored as.
 *
 * @param nodes the labels and properties of each node, by record ID
 */
record GraphSnapshot(Map<String, Object> nodes, List<Relationship> relationships) {

  /**
   * A relationship as its record has it, or as one of its two nodes lists it: a traversal reads the lists and a scan the records, so a
   * snapshot holds all three. Its record ID, its type and properties, and the record IDs of its two ends.
   */
  record Relationship(String rid, Object content, String from, String to) {
  }

  static GraphSnapshot of(final Database database) {
    return of(database, Integer.MAX_VALUE);
  }

  /**
   * {@link #of(Database)}, refused past {@code maxRecords} nodes, or as many relationships. Inside a transaction that holds changes, the
   * graph as the transaction sees it.
   *
   * @throws NotComparableException when the graph is larger
   */
  static GraphSnapshot of(final Database database, final int maxRecords) {
    final Map<String, Object> nodes = new HashMap<>();
    final List<Relationship> records = new ArrayList<>();
    final List<Relationship> listed = new ArrayList<>();
    for (final DocumentType type : database.getSchema().getTypes()) {
      if (!(type instanceof VertexType) && !(type instanceof EdgeType))
        continue;
      for (final Iterator<Record> iterator = database.iterateType(type.getName(), false); iterator.hasNext(); ) {
        final Record record = iterator.next();
        if (record instanceof Vertex vertex) {
          nodes.put(rid(vertex), content(vertex));
          for (final Edge edge : vertex.getEdges(Vertex.DIRECTION.OUT))
            listed.add(new Relationship(rid(edge), List.of("listed as outgoing", content(edge)), rid(vertex), end(edge, true)));
          for (final Edge edge : vertex.getEdges(Vertex.DIRECTION.IN))
            listed.add(new Relationship(rid(edge), List.of("listed as incoming", content(edge)), end(edge, false), rid(vertex)));
        } else if (record instanceof Edge edge)
          records.add(new Relationship(rid(edge), content(edge), rid(edge.getOut()), rid(edge.getIn())));
        if (nodes.size() > maxRecords || records.size() > maxRecords || listed.size() / 2 > maxRecords)
          throw new NotComparableException(WriteSkip.GRAPH_TOO_LARGE, "more than " + maxRecords + " nodes or relationships");
      }
    }
    records.addAll(listed);
    return new GraphSnapshot(nodes, records);
  }

  /**
   * This snapshot with the record ID added to the content of each record that {@code before} holds: two snapshots of one database then
   * tell the records they both started from apart, whatever their content.
   */
  GraphSnapshot knowing(final GraphSnapshot before) {
    final Map<String, Object> known = new HashMap<>();
    for (final Map.Entry<String, Object> node : nodes.entrySet())
      known.put(node.getKey(),
          before.nodes.containsKey(node.getKey()) ? List.of(node.getKey(), node.getValue()) : node.getValue());
    final Set<String> knownRelationships = new HashSet<>();
    for (final Relationship relationship : before.relationships)
      knownRelationships.add(relationship.rid);
    final List<Relationship> all = new ArrayList<>(relationships.size());
    for (final Relationship relationship : relationships)
      all.add(knownRelationships.contains(relationship.rid) ?
          new Relationship(relationship.rid, List.of(relationship.rid, relationship.content), relationship.from, relationship.to) :
          relationship);
    return new GraphSnapshot(known, all);
  }

  /** The labels and properties of a node, the type and properties of another record, as the record given shows them. */
  static Object content(final Identifiable record) {
    if (!(record instanceof Document document))
      return "a record ID";
    try {
      return List.of(document instanceof Vertex vertex ? Labels.getLabels(vertex) : document.getTypeName(),
          properties(document.propertiesAsMap()));
    } catch (final RecordNotFoundException e) {
      return "deleted before it was read";
    }
  }

  /** The node at an end of a relationship that a node lists, none where the record of the relationship is gone. */
  private static String end(final Edge edge, final boolean in) {
    try {
      return rid(in ? edge.getIn() : edge.getOut());
    } catch (final RecordNotFoundException e) {
      return "none";
    }
  }

  private static Object properties(final Map<String, Object> properties) {
    return new TreeMap<>((Map<?, ?>) RowComparison.normalize(properties));
  }

  private static String rid(final Identifiable record) {
    return record.getIdentity().toString();
  }

  /**
   * The nodes of two graphs told apart by content: their labels and properties, then the relationships they hold and the nodes at the
   * other end of them, as far as that goes on telling nodes apart (colour refinement). Nodes that are still tied then are paired one
   * by one, until a pairing makes the two graphs the same or none does. A graph with too many of them to try is refused, and so is a
   * row that holds one of them: a fixture gives its nodes an id.
   */
  static final class Comparison {
    /** How many pairs of tied nodes are tried before the graphs are refused. */
    static final int MAX_PAIRS = 1_000;
    /** The number of a node paired by hand: refining gives the pair a number of its own. */
    private static final int PAIRED    = -2;

    private final GraphSnapshot legacy;
    private final GraphSnapshot optimized;
    private final Numbers       numbers;
    private       int           pairsLeft;

    /** The number of each node of the two graphs, the same for nodes that cannot be told apart, in either graph. */
    private record Numbers(Map<String, Integer> legacy, Map<String, Integer> optimized) {
      private int count() {
        final Set<Integer> distinct = new HashSet<>(legacy.values());
        distinct.addAll(optimized.values());
        return distinct.size();
      }
    }

    Comparison(final GraphSnapshot legacy, final GraphSnapshot optimized) {
      this(legacy, optimized, MAX_PAIRS);
    }

    Comparison(final GraphSnapshot legacy, final GraphSnapshot optimized, final int maxPairs) {
      this.legacy = legacy;
      this.optimized = optimized;
      this.pairsLeft = maxPairs;
      final Map<Object, Integer> contents = new HashMap<>();
      numbers = refine(new Numbers(number(legacy.nodes, contents), number(optimized.nodes, contents)));
    }

    /**
     * Whether the two graphs are the same.
     *
     * @throws NotComparableException when they hold too many tied nodes to tell
     */
    boolean sameGraph() {
      return sameGraph(numbers);
    }

    private boolean sameGraph(final Numbers numbers) {
      if (!RowComparison.sameMultiset(new ArrayList<>(numbers.legacy.values()), new ArrayList<>(numbers.optimized.values()))
          || !RowComparison.sameMultiset(relationships(legacy, numbers.legacy), relationships(optimized, numbers.optimized)))
        return false;
      final String tied = tiedToATiedNode(numbers.legacy);
      if (tied == null)
        return true;
      final Integer number = numbers.legacy.get(tied);
      for (final Map.Entry<String, Integer> candidate : numbers.optimized.entrySet())
        if (candidate.getValue().equals(number)) {
          if (pairsLeft-- <= 0)
            throw new NotComparableException(WriteSkip.TIED_NODES,
                "too many nodes of the same content are linked to each other to compare the graphs: give the nodes an id");
          final Map<String, Integer> pairedLegacy = new HashMap<>(numbers.legacy);
          final Map<String, Integer> pairedOptimized = new HashMap<>(numbers.optimized);
          pairedLegacy.put(tied, PAIRED);
          pairedOptimized.put(candidate.getKey(), PAIRED);
          if (sameGraph(refine(new Numbers(pairedLegacy, pairedOptimized))))
            return true;
        }
      return false;
    }

    /**
     * A node of the legacy graph that shares its number and has a relationship with a node that shares its own, null without one.
     * Without one, tied nodes hold the same relationships to the same nodes, so that any way to pair them gives the same graph.
     */
    private String tiedToATiedNode(final Map<String, Integer> numbers) {
      final Map<Integer, Integer> sharing = new HashMap<>();
      for (final Integer number : numbers.values())
        sharing.merge(number, 1, Integer::sum);
      for (final Relationship relationship : legacy.relationships)
        if (sharing.getOrDefault(numberOf(relationship.from, numbers), 0) > 1
            && sharing.getOrDefault(numberOf(relationship.to, numbers), 0) > 1)
          return relationship.from;
      return null;
    }

    private Numbers refine(final Numbers start) {
      Numbers numbers = start;
      for (int told = 0; numbers.count() > told; ) {
        told = numbers.count();
        final Map<Object, Integer> surroundings = new HashMap<>();
        numbers = new Numbers(number(surroundings(legacy, numbers.legacy), surroundings),
            number(surroundings(optimized, numbers.optimized), surroundings));
      }
      return numbers;
    }

    /**
     * What stands for a record in the legacy graph, equal to what {@link #inOptimized} answers for the same record of the other one:
     * the number of a node, the content of a relationship and the numbers of its ends. Null for a record the graph does not hold.
     *
     * @throws NotComparableException when the graph holds another node, or another relationship, that is equal to the record
     */
    Object inLegacy(final Identifiable record) {
      return in(legacy, numbers.legacy, rid(record));
    }

    Object inOptimized(final Identifiable record) {
      return in(optimized, numbers.optimized, rid(record));
    }

    private static Object in(final GraphSnapshot graph, final Map<String, Integer> numbers, final String rid) {
      final Integer node = numbers.get(rid);
      if (node != null)
        return single(node, new ArrayList<>(numbers.values()));
      for (final Relationship relationship : graph.relationships)
        if (relationship.rid.equals(rid))
          return single(withEnds(relationship, numbers), relationships(graph, numbers));
      return null;
    }

    private static Object single(final Object place, final List<Object> places) {
      if (Collections.frequency(places, place) > 1)
        throw new NotComparableException(WriteSkip.ROW_HOLDS_ONE_OF_EQUAL_RECORDS,
            "a row holds one of several records the graph does not tell apart: give the nodes and relationships an id");
      return place;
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
