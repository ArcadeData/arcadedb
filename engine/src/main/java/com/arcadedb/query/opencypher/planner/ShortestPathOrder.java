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
package com.arcadedb.query.opencypher.planner;

import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.ShortestPathPattern;
import com.arcadedb.query.opencypher.ast.WhereClause;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * What the search of a {@code shortestPath()} pattern waits for (#15593). A {@code WHERE} on the path limits the search, so what else it
 * reads has to be bound first, wherever the clause writes it: {@code MATCH p = shortestPath((a)-[*]-(b)), (c) WHERE length(p) > c.min}.
 * The steps and the plans both ask here, so they search for the same paths.
 */
public final class ShortestPathOrder {
  private ShortestPathOrder() {
  }

  public static boolean hasShortestPath(final List<MatchClause> matches) {
    if (matches != null)
      for (final MatchClause match : matches)
        if (match.hasPathPatterns())
          for (final PathPattern pattern : match.getPathPatterns())
            if (pattern instanceof ShortestPathPattern)
              return true;
    return false;
  }

  /** The names the search binds: the one of the path and the one of its relationships, where the pattern has them. */
  public static Set<String> namesOf(final ShortestPathPattern search) {
    final Set<String> names = new HashSet<>();
    if (search.hasPathVariable())
      names.add(search.getPathVariable());
    for (final RelationshipPattern relationship : search.getRelationships())
      names.addAll(relationship.getBoundNames());
    return names;
  }

  /**
   * The names the search of a pattern of {@code clause} waits for: those a condition on the path, the map or the WHERE of its
   * relationship, or the map of one of its ends reads, and that another pattern of the clause or of the clauses {@code before} it binds.
   */
  public static Set<String> awaitedBy(final ShortestPathPattern search, final MatchClause clause, final List<MatchClause> before) {
    final Set<String> candidates = new HashSet<>();
    for (final MatchClause match : before)
      if (match.hasPathPatterns())
        for (final PathPattern pattern : match.getPathPatterns())
          CypherExecutionPlanner.addNamesOf(pattern, candidates);
    final Set<String> names = namesOf(search);
    for (final PathPattern pattern : clause.getPathPatterns())
      if (pattern != search && !reads(pattern, names))
        CypherExecutionPlanner.addNamesOf(pattern, candidates);
    candidates.removeAll(names);
    candidates.removeAll(CypherExecutionPlanner.pathVariables(search));
    if (candidates.isEmpty())
      return candidates;

    final List<CypherReferencedVariables> conditions = new ArrayList<>();
    final WhereClause where = clause.getWhereClause();
    if (where != null && where.getConditionExpression() != null && !names.isEmpty())
      for (final BooleanExpression conjunct : WhereClause.conjuncts(where.getConditionExpression())) {
        final CypherReferencedVariables read = CypherReferencedVariables.freeOf(conjunct);
        if (read.referencesAny(names))
          conditions.add(read);
      }
    for (final NodePattern end : search.getNodes())
      addConditions(end.getProperties(), conditions);
    for (final RelationshipPattern relationship : search.getRelationships()) {
      addConditions(relationship.getProperties(), conditions);
      if (relationship.hasWhereExpression())
        conditions.add(CypherReferencedVariables.freeOf(relationship.getWhereExpression()));
    }
    candidates.removeIf(name -> conditions.stream().noneMatch(read -> read.referencesAny(Set.of(name))));
    return candidates;
  }

  private static void addConditions(final Map<String, Object> properties, final List<CypherReferencedVariables> conditions) {
    if (properties != null)
      for (final Object value : properties.values())
        if (value instanceof Expression expression)
          conditions.add(CypherReferencedVariables.of(expression));
  }

  /**
   * The names only the patterns of {@code clause} bind that read the path of {@code search}: they come after it, and it reads none of them.
   *
   * @param before the clauses of the run before this one
   * @param bound  the names the input rows of the run hold
   */
  public static Set<String> boundAfter(final ShortestPathPattern search, final MatchClause clause, final List<MatchClause> before,
      final Set<String> bound) {
    final Set<String> after = new HashSet<>();
    final Set<String> names = namesOf(search);
    final Set<String> known = new HashSet<>(CypherExecutionPlanner.pathVariables(search));
    for (final PathPattern pattern : clause.getPathPatterns())
      if (pattern != search)
        CypherExecutionPlanner.addNamesOf(pattern, reads(pattern, names) ? after : known);
    if (after.isEmpty())
      return after;
    for (final MatchClause match : before)
      if (match.hasPathPatterns())
        for (final PathPattern pattern : match.getPathPatterns())
          CypherExecutionPlanner.addNamesOf(pattern, known);
    after.removeAll(known);
    after.removeAll(bound);
    return after;
  }

  /**
   * The patterns of a clause in the order the steps match them: as they are given, but each shortest path after what its search waits
   * for, and after it the patterns that read it. Where two wait for each other, the first one comes first, after the ends of the other that
   * it reads: those are matched as patterns of their own.
   */
  public static List<PathPattern> ordered(final List<PathPattern> patterns, final MatchClause clause, final Set<String> bound) {
    if (patterns.size() < 2 || patterns.stream().noneMatch(ShortestPathPattern.class::isInstance))
      return patterns;
    final List<PathPattern> left = new ArrayList<>(patterns);
    final List<PathPattern> ordered = new ArrayList<>(patterns.size());
    // A name a pattern before it binds keeps nothing waiting, whatever other pattern writes it once more
    final Set<String> known = new HashSet<>(bound);
    while (!left.isEmpty()) {
      int next = -1;
      for (int i = 0; i < left.size() && next < 0; i++)
        if (!waits(left.get(i), left, clause, known))
          next = i;
      if (next < 0) {
        next = 0;
        if (left.getFirst() instanceof ShortestPathPattern search)
          addEndsReadBy(search, left, clause, known, ordered);
      }
      final PathPattern pattern = left.remove(next);
      ordered.add(pattern);
      CypherExecutionPlanner.addNamesOf(pattern, known);
    }
    return ordered;
  }

  /** Adds the ends of the other searches of {@code left} that {@code search} waits for and nothing binds before it, to {@code ordered} and to {@code known}. */
  private static void addEndsReadBy(final ShortestPathPattern search, final List<PathPattern> left, final MatchClause clause,
      final Set<String> known, final List<PathPattern> ordered) {
    final Set<String> read = awaitedBy(search, clause, List.of());
    read.removeAll(known);
    for (final PathPattern other : left)
      if (other != search && other instanceof ShortestPathPattern)
        for (final NodePattern end : other.getNodes())
          if (end.getVariable() != null && read.remove(end.getVariable())) {
            // A map that reads another name is left to the search the end is of: the name may not be bound yet
            ordered.add(new PathPattern(readsAName(end) ? end.withProperties(null) : end));
            known.add(end.getVariable());
          }
  }

  private static boolean readsAName(final NodePattern node) {
    final List<CypherReferencedVariables> values = new ArrayList<>();
    addConditions(node.getProperties(), values);
    return values.stream().anyMatch(read -> !read.isComplete() || !read.getNames().isEmpty());
  }

  private static boolean waits(final PathPattern pattern, final List<PathPattern> left, final MatchClause clause, final Set<String> bound) {
    final Set<String> names = new HashSet<>();
    for (final PathPattern other : left)
      if (other != pattern)
        if (pattern instanceof ShortestPathPattern)
          CypherExecutionPlanner.addNamesOf(other, names);
        else if (other instanceof ShortestPathPattern search)
          names.addAll(namesOf(search));
    names.removeAll(bound);
    return pattern instanceof ShortestPathPattern search ? !Collections.disjoint(awaitedBy(search, clause, List.of()), names) :
        reads(pattern, names);
  }

  private static boolean reads(final PathPattern pattern, final Set<String> names) {
    return !names.isEmpty() && CypherReferencedVariables.of(pattern).referencesAny(names);
  }
}
