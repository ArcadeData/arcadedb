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
package com.arcadedb.query.opencypher;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.WhereClause;
import com.arcadedb.query.opencypher.executor.IdSeekValues;
import com.arcadedb.query.opencypher.executor.RowIdLookup;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;

import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * Which end of a pattern the vertices of a database with links (issue #15819) can match. A pattern starts from the vertices of the database
 * it runs on, so starting from an end that only a linked database has answers nothing. The edges of a linked database that end in this one
 * are known here by the vertices they end in, whatever the pattern calls their other end.
 */
public final class LinkedPatterns {
  private LinkedPatterns() {
  }

  /** Whether there are types and the database has none of them: the edges are in a linked database. */
  public static boolean areStoredElsewhere(final Schema schema, final List<String> edgeTypes) {
    if (edgeTypes == null || edgeTypes.isEmpty() || !DatabaseLinks.hasLinks(schema))
      return false;
    for (final String type : edgeTypes)
      if (schema.getTypeOrNull(type) instanceof EdgeType)
        return false;
    return true;
  }

  public static boolean hasAnyType(final Schema schema, final List<String> labels) {
    if (labels != null)
      for (final String label : labels)
        if (schema.getTypeOrNull(label) != null)
          return true;
    return false;
  }

  /**
   * Whether the vertices a node of the pattern matches are in a linked database: it has labels this database does not have, or it is the
   * source of a relationship stored elsewhere. An unlabelled node is taken for one when the other end of the relationship has a label of this
   * database, also when this database has the edge type: a linked one can have a type of the same name (issue #16237). That is not looked up,
   * because a plan is kept while the types of a linked database change, and is shared by users who do not have the same grants there.
   *
   * @param direction the direction of the relationship seen from the node
   */
  public static boolean isElsewhere(final Schema schema, final List<String> labels, final List<String> edgeTypes, final Direction direction,
      final List<String> otherLabels) {
    final boolean unlabelled = labels == null || labels.isEmpty();
    if (!unlabelled && !hasAnyType(schema, labels))
      return true;
    if (direction == Direction.IN)
      return false;
    if (direction == Direction.OUT && areStoredElsewhere(schema, edgeTypes))
      return true;
    return unlabelled && hasAnyType(schema, otherLabels);
  }

  /**
   * Whether the condition gives the id of the node, so its record is read whatever database it is in. {@code id(n) IN list} does only when the
   * list is one the caller passed: a list of the input row is compared with the nodes of a scan, which stays in this database.
   */
  public static boolean isPinnedById(final BooleanExpression condition, final String variable) {
    if (condition == null || variable == null)
      return false;
    if (IdSeekValues.find(condition, variable) != null)
      return true;
    for (final BooleanExpression conjunct : WhereClause.conjuncts(condition))
      if (conjunct instanceof ComparisonExpression comparison && comparison.getOperator() == ComparisonExpression.Operator.EQUALS
          && (RowIdLookup.isIdOf(comparison.getLeft(), variable) || RowIdLookup.isIdOf(comparison.getRight(), variable)))
        return true;
    return false;
  }

  /**
   * Whether the pattern has to be walked from its last node: its first one is in a linked database, and the last one is not. Not when the
   * first one is only taken for linked because of its neighbour, by a type this database has too, and the last one can be linked as well:
   * the walk as written finds what is here, the one from the last node can find nothing.
   */
  public static boolean startsElsewhere(final Schema schema, final PathPattern pattern) {
    if (!DatabaseLinks.hasLinks(schema) || pattern.getRelationshipCount() == 0)
      return false;
    final int last = pattern.getRelationshipCount();
    final RelationshipPattern first = pattern.getRelationship(0);
    if (!isElsewhere(schema, pattern, 0, 1, first, false) || isElsewhere(schema, pattern, last, last - 1, pattern.getRelationship(last - 1), true))
      return false;
    final boolean canStartHere = !pattern.getFirstNode().hasLabels() && hasAnyType(schema, first.getTypes());
    return last == 1 || !canStartHere || !canEndElsewhere(schema, pattern);
  }

  /**
   * Whether the last hop goes to the last node over edges of this database. They can end in a linked one, which keeps no trace of them, also
   * when this database has the label of the node: a walk from the vertices it has here misses them.
   */
  private static boolean canEndElsewhere(final Schema schema, final PathPattern pattern) {
    final RelationshipPattern hop = pattern.getRelationship(pattern.getRelationshipCount() - 1);
    return hop.getDirection() != Direction.IN && !areStoredElsewhere(schema, hop.getTypes());
  }

  /**
   * The position of the node a pattern has to be walked from in both directions, because both its ends are, or the first one is and the last
   * one can be, in a linked database and that one is not; -1 when an end will do, or no node is known to be here.
   */
  public static int middleToStartFrom(final Schema schema, final PathPattern pattern) {
    final int last = pattern.getRelationshipCount();
    if (last < 2 || !DatabaseLinks.hasLinks(schema) || !isElsewhere(schema, pattern, 0, 1, pattern.getRelationship(0), false))
      return -1;
    final boolean endsElsewhere = isElsewhere(schema, pattern, last, last - 1, pattern.getRelationship(last - 1), true);
    if (!endsElsewhere && !canEndElsewhere(schema, pattern))
      return -1;
    for (int i = 1; i < last; i++) {
      final RelationshipPattern before = pattern.getRelationship(i - 1);
      final RelationshipPattern after = pattern.getRelationship(i);
      if (isElsewhere(schema, pattern, i, i + 1, after, false) || isElsewhere(schema, pattern, i, i - 1, before, true))
        continue;
      // Without a label it is a scan of every vertex: only when no end will do
      if (hasAnyType(schema, pattern.getNode(i).getLabels())
          || endsElsewhere && (before.getDirection() == Direction.OUT && areStoredElsewhere(schema, before.getTypes())
          || after.getDirection() == Direction.IN && areStoredElsewhere(schema, after.getTypes())))
        return i;
    }
    return -1;
  }

  private static boolean isElsewhere(final Schema schema, final PathPattern pattern, final int node, final int other,
      final RelationshipPattern relationship, final boolean fromItsEnd) {
    final NodePattern pinned = pattern.getNode(node);
    if (pinned.hasDynamicLabels())
      return false;
    final Direction direction = fromItsEnd ? relationship.getDirection().reverse() : relationship.getDirection();
    return isElsewhere(schema, pinned.getLabels(), relationship.getTypes(), direction, pattern.getNode(other).getLabels());
  }

  /**
   * Whether the vertex {@code node} can carry the labels, asked before it is loaded: a linked vertex is read with the grants the caller has in
   * its database, so loading one the labels leave out would refuse a caller who may not read it. True for a vertex of this database, which is
   * tested when it is reached, and for one whose type is not known, which fails when it is followed.
   *
   * @throws SecurityException when the vertex is linked and the caller may not access its database, or read one of the labels there
   */
  public static boolean canCarry(final Database database, final RID node, final List<String> labels, final boolean disjunction) {
    if (labels == null || labels.isEmpty() || RID.linkOf(node.getBucketId()) == 0)
      return true;
    final DocumentType type = DatabaseLinks.typeOf(database, node, labels);
    return type == null || Labels.matches(type, labels, disjunction);
  }

  /** {@link #canCarry(Database, RID, List, boolean)} for the labels of an expansion, null for any vertex. */
  public static boolean canCarry(final Database database, final RID node, final TargetLabels labels) {
    return labels == null || canCarry(database, node, labels.alternatives(), true);
  }

  /** {@link #canCarry(Database, RID, List, boolean)} for the end of {@code edge} a hop from {@code source} reaches. */
  public static boolean canReach(final Database database, final Edge edge, final Vertex source, final Vertex.DIRECTION direction,
      final List<String> labels, final boolean disjunction) {
    return labels == null || labels.isEmpty() || !DatabaseLinks.hasLinks(database)
        || canCarry(database, isFarEndIn(edge, source, direction) ? edge.getIn() : edge.getOut(), labels, disjunction);
  }

  /** {@link #canReach(Database, Edge, Vertex, Vertex.DIRECTION, List, boolean)} for the labels of an expansion, null for any vertex. */
  public static boolean canReach(final Database database, final Edge edge, final Vertex source, final Vertex.DIRECTION direction,
      final TargetLabels labels) {
    return labels == null || canReach(database, edge, source, direction, labels.alternatives(), true);
  }

  /**
   * The neighbours of {@code source} that {@link #canCarry} the labels, for a database with links: the vertex API loads each linked neighbour
   * before its labels can be tested. A self-loop is answered twice when the hop is undirected, as the vertex API does.
   */
  public static Iterator<Vertex> neighbours(final CommandContext context, final Vertex source, final Vertex.DIRECTION direction,
      final String[] edgeTypes, final List<String> labels, final boolean disjunction) {
    final DatabaseInternal database = context.getDatabase();
    final String[] types = edgeTypes != null ? edgeTypes : new String[0];
    // The outgoing edges of a vertex of this database are here, and are followed without being read
    final Iterator<Edge> edges = direction == Vertex.DIRECTION.OUT && source instanceof VertexInternal internal ?
        database.getGraphEngine().getEdgesKnowingEndpoints(internal, direction, types) :
        IncomingEdgeLookup.getEdges(context, source, direction, types);
    return new Iterator<>() {
      private Vertex next;

      @Override
      public boolean hasNext() {
        while (next == null && edges.hasNext())
          try {
            final Edge edge = edges.next();
            final boolean farEndIsIn = isFarEndIn(edge, source, direction);
            if (canCarry(database, farEndIsIn ? edge.getIn() : edge.getOut(), labels, disjunction))
              next = farEndIsIn ? edge.getInVertex() : edge.getOutVertex();
          } catch (final RecordNotFoundException e) {
            GhostEdgeReporter.reportSkipped(e);
          }
        return next != null;
      }

      @Override
      public Vertex next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Vertex result = next;
        next = null;
        return result;
      }
    };
  }

  private static boolean isFarEndIn(final Edge edge, final Vertex source, final Vertex.DIRECTION direction) {
    return direction == Vertex.DIRECTION.OUT || direction != Vertex.DIRECTION.IN && edge.getOut().equals(source.getIdentity());
  }
}
