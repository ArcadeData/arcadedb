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
package com.arcadedb.query.opencypher.ast;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Represents a complete path pattern in a Cypher query.
 * A path pattern consists of alternating nodes and relationships.
 * <p>
 * Examples:
 * - (a)-[r]->(b) - simple path with two nodes and one relationship
 * - (a:Person)-[:KNOWS]->(b:Person)-[:WORKS_FOR]->(c:Company) - multi-hop path
 * - (a)-[*1..3]->(b) - variable-length path
 */
public class PathPattern {
  private final List<NodePattern> nodes;
  private final List<RelationshipPattern> relationships;
  private final String pathVariable;
  private final PathMode pathMode;

  /**
   * Creates a path pattern with nodes, relationships, path variable, and path mode.
   *
   * @param nodes         list of node patterns
   * @param relationships list of relationship patterns
   * @param pathVariable  optional variable name for the entire path
   * @param pathMode      optional path mode (WALK, TRAIL, ACYCLIC); null means use default (TRAIL)
   */
  public PathPattern(final List<NodePattern> nodes, final List<RelationshipPattern> relationships,
      final String pathVariable, final PathMode pathMode) {
    if (nodes == null || nodes.isEmpty()) {
      throw new IllegalArgumentException("Path pattern must have at least one node");
    }
    if (relationships != null && relationships.size() != nodes.size() - 1) {
      throw new IllegalArgumentException(
          "Path pattern must have exactly (nodes.size - 1) relationships. Got " + nodes.size() + " nodes and " + relationships
              .size() + " relationships");
    }

    this.nodes = new ArrayList<>(nodes);
    this.relationships = relationships != null ? new ArrayList<>(relationships) : Collections.emptyList();
    this.pathVariable = pathVariable;
    this.pathMode = pathMode;
  }

  /**
   * Creates a path pattern with nodes and relationships.
   */
  public PathPattern(final List<NodePattern> nodes, final List<RelationshipPattern> relationships,
      final String pathVariable) {
    this(nodes, relationships, pathVariable, null);
  }

  /**
   * Creates a simple path pattern with a single node.
   */
  public PathPattern(final NodePattern node) {
    this(Collections.singletonList(node), Collections.emptyList(), null, null);
  }

  /**
   * Creates a simple path pattern with two nodes and one relationship.
   */
  public PathPattern(final NodePattern node1, final RelationshipPattern relationship, final NodePattern node2) {
    this(List.of(node1, node2), List.of(relationship), null, null);
  }

  /**
   * Creates a path pattern with nodes and relationships (no path variable).
   */
  public PathPattern(final List<NodePattern> nodes, final List<RelationshipPattern> relationships) {
    this(nodes, relationships, null, null);
  }

  /**
   * Returns the list of node patterns in this path.
   *
   * @return list of node patterns
   */
  public List<NodePattern> getNodes() {
    return Collections.unmodifiableList(nodes);
  }

  /**
   * Returns the list of relationship patterns in this path.
   *
   * @return list of relationship patterns
   */
  public List<RelationshipPattern> getRelationships() {
    return Collections.unmodifiableList(relationships);
  }

  /**
   * Returns the variable name for the entire path.
   *
   * @return path variable or null
   */
  public String getPathVariable() {
    return pathVariable;
  }

  /**
   * Returns the path mode (WALK, TRAIL, ACYCLIC) or null if not explicitly set.
   */
  public PathMode getPathMode() {
    return pathMode;
  }

  /**
   * A copy of this pattern over other node patterns, keeping everything else - relationships, path variable, path mode and,
   * through the override, the kind of pattern it is. The rewrites that move a predicate out of a node pattern rebuild the
   * path with this, so a {@code shortestPath(...)} stays a shortest-path pattern (issue #9940).
   *
   * @param newNodes the node patterns of the copy, as many as this pattern has
   */
  public PathPattern withNodes(final List<NodePattern> newNodes) {
    return new PathPattern(newNodes, relationships, pathVariable, pathMode);
  }

  /**
   * A copy of this pattern over other node and relationship patterns, keeping the path variable and the path mode. Unlike
   * {@link #withNodes} it does not keep a subclass: the caller answers for the kind of pattern it rewrites.
   */
  public PathPattern withElements(final List<NodePattern> newNodes, final List<RelationshipPattern> newRelationships) {
    return new PathPattern(newNodes, newRelationships, pathVariable, pathMode);
  }

  /**
   * Returns the effective path mode: the explicit mode if set, otherwise TRAIL (the GQL default).
   */
  public PathMode getEffectivePathMode() {
    return pathMode != null ? pathMode : PathMode.TRAIL;
  }

  /**
   * Whether {@code ACYCLIC} has to be checked over the whole assembled path (issue #14826). A lone variable-length hop checks it
   * while it walks; every other shape - a fixed hop, a quantified group, several segments - is bound one part at a time, and no
   * part sees the vertices of the others.
   */
  public boolean needsAcyclicPathCheck() {
    if (pathMode != PathMode.ACYCLIC || relationships.isEmpty())
      return false;
    final RelationshipPattern only = relationships.size() == 1 ? relationships.getFirst() : null;
    return only == null || !only.isVariableLength() || only instanceof QuantifiedPathPattern;
  }

  /**
   * Returns true if this path has a variable name.
   *
   * @return true if path is named
   */
  public boolean hasPathVariable() {
    return pathVariable != null && !pathVariable.isEmpty();
  }

  /**
   * Returns the number of nodes in this path.
   *
   * @return node count
   */
  public int getNodeCount() {
    return nodes.size();
  }

  /**
   * Returns the number of relationships in this path.
   *
   * @return relationship count
   */
  public int getRelationshipCount() {
    return relationships.size();
  }

  /**
   * Returns true if this is a simple single-node pattern.
   *
   * @return true if only one node with no relationships
   */
  public boolean isSingleNode() {
    return nodes.size() == 1 && relationships.isEmpty();
  }

  /**
   * Returns true if this path contains any variable-length relationships.
   *
   * @return true if contains variable-length patterns
   */
  public boolean hasVariableLengthRelationships() {
    return relationships.stream().anyMatch(RelationshipPattern::isVariableLength);
  }

  /**
   * Returns the first node in the path.
   *
   * @return first node pattern
   */
  public NodePattern getFirstNode() {
    return nodes.get(0);
  }

  /**
   * Returns the last node in the path.
   *
   * @return last node pattern
   */
  public NodePattern getLastNode() {
    return nodes.get(nodes.size() - 1);
  }

  /**
   * Returns a node at the specified index.
   *
   * @param index node index
   * @return node pattern at index
   */
  public NodePattern getNode(final int index) {
    return nodes.get(index);
  }

  /**
   * Returns a relationship at the specified index.
   *
   * @param index relationship index
   * @return relationship pattern at index
   */
  public RelationshipPattern getRelationship(final int index) {
    return relationships.get(index);
  }

  @Override
  public String toString() {
    final StringBuilder sb = new StringBuilder();
    if (pathMode != null)
      sb.append(pathMode.name()).append(' ');
    if (pathVariable != null)
      sb.append(pathVariable).append(" = ");

    for (int i = 0; i < nodes.size(); i++) {
      sb.append(nodes.get(i));
      if (i < relationships.size()) {
        sb.append(relationships.get(i));
      }
    }
    return sb.toString();
  }
}
