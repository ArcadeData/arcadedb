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

import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.WhereClause;
import com.arcadedb.query.opencypher.executor.IdSeekValues;
import com.arcadedb.query.opencypher.executor.RowIdLookup;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;

import java.util.List;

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
   * source of a relationship stored elsewhere. An unlabelled node is taken for one when the other end of an untyped, or undirected,
   * relationship has a label of this database.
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
    final boolean storedElsewhere = areStoredElsewhere(schema, edgeTypes);
    if (storedElsewhere && direction == Direction.OUT)
      return true;
    return (storedElsewhere || edgeTypes == null || edgeTypes.isEmpty()) && unlabelled && hasAnyType(schema, otherLabels);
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

  /** Whether the pattern has to be walked from its last node: its first one is in a linked database, and the last one is not. */
  public static boolean startsElsewhere(final Schema schema, final PathPattern pattern) {
    if (!DatabaseLinks.hasLinks(schema) || pattern.getRelationshipCount() == 0)
      return false;
    final int last = pattern.getRelationshipCount() - 1;
    return isElsewhere(schema, pattern, 0, 1, pattern.getRelationship(0), false) && !isElsewhere(schema, pattern, last + 1, last,
        pattern.getRelationship(last), true);
  }

  /**
   * The position of the node a pattern has to be walked from in both directions, because both its ends are in a linked database and that one
   * is not; -1 when an end will do, or no node is known to be here.
   */
  public static int middleToStartFrom(final Schema schema, final PathPattern pattern) {
    final int last = pattern.getRelationshipCount();
    if (last < 2 || !DatabaseLinks.hasLinks(schema) || !isElsewhere(schema, pattern, 0, 1, pattern.getRelationship(0), false)
        || !isElsewhere(schema, pattern, last, last - 1, pattern.getRelationship(last - 1), true))
      return -1;
    for (int i = 1; i < last; i++) {
      final RelationshipPattern before = pattern.getRelationship(i - 1);
      final RelationshipPattern after = pattern.getRelationship(i);
      if (isElsewhere(schema, pattern, i, i + 1, after, false) || isElsewhere(schema, pattern, i, i - 1, before, true))
        continue;
      if (hasAnyType(schema, pattern.getNode(i).getLabels())
          || before.getDirection() == Direction.OUT && areStoredElsewhere(schema, before.getTypes())
          || after.getDirection() == Direction.IN && areStoredElsewhere(schema, after.getTypes()))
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
}
