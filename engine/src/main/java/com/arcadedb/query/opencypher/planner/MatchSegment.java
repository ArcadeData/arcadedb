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

import com.arcadedb.query.opencypher.LoadCSVRowContext;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.CallClause;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CreateClause;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.LoadCSVClause;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.MergeClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.OrderByClause;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.ReturnClause;
import com.arcadedb.query.opencypher.ast.ShortestPathPattern;
import com.arcadedb.query.opencypher.ast.SimpleCypherStatement;
import com.arcadedb.query.opencypher.ast.SubqueryClause;
import com.arcadedb.query.opencypher.ast.UnwindClause;
import com.arcadedb.query.opencypher.ast.WhereClause;
import com.arcadedb.query.opencypher.ast.WithClause;
import com.arcadedb.query.opencypher.executor.operators.InputRows;
import com.arcadedb.query.opencypher.executor.steps.SubqueryStep;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalPlan;
import com.arcadedb.query.opencypher.parser.ReturnScope;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * A run of consecutive MATCH clauses of a statement, which the optimizer can plan on its own (#15769). The clauses before it hand
 * it its input rows; the clauses after it read what it binds. An OPTIONAL MATCH is a run of its own (#15593): its WHERE must not drop
 * the rows of the clauses beside it.
 *
 * @param firstClause the position of its first MATCH clause in {@link CypherStatement#getClausesInOrder()}
 * @param lastClause  the position of its last MATCH clause there
 * @param matches     its MATCH clauses, in order
 * @param boundNodes  the node variables of its patterns the input row binds
 * @param boundNames  every name the input row holds, for an OPTIONAL MATCH the number of the row too, and for a segment that reads them
 *                    the line and the file of the LOAD CSV, but those the segment binds anew. Exact when
 *                    {@code knowsItsInput}: {@link CypherExecutionPlanner#segmentRoute} keeps any other segment on the steps
 * @param readLater   the names the row holds after the segment that a later clause may read. When a later clause reads what
 *                    cannot be listed (a {@code RETURN *}, a {@code WITH DISTINCT *}, a write), every name
 *                    the row holds counts as read
 * @param knowsItsInput whether {@code boundNames} are all the names of the input row: not after a CALL whose columns only the run
 *                    knows (#15593)
 * @param seeded      whether the statement is the body of a subquery, which starts from a row of the enclosing statement (#15593)
 */
public record MatchSegment(int firstClause, int lastClause, List<MatchClause> matches, Set<String> boundNodes,
                           Set<String> boundNames, Set<String> readLater, boolean knowsItsInput, boolean seeded) {

  /** Whether rows come to the segment: those of the clause before it, or for the first clause of a subquery body its seed row. */
  public boolean readsInputRows() {
    return seeded || firstClause > 0;
  }

  /** Whether it is an OPTIONAL MATCH: every input row is handed on, with nulls when it has no match. */
  public boolean isOptional() {
    return matches.getFirst().isOptional();
  }

  /**
   * The position of the last clause of the run of MATCH clauses that starts at {@code first}. A named path is assembled when every hop
   * of its run is done, so a run ends before the next clause when that one would only multiply rows a path has yet to decide, or finds
   * its nodes by one (see {@link #hasToWaitForAPath}). It ends too before a clause that names one of its relationships again, or with a
   * pattern nothing joins to it (see {@link #startsFromItsRows}), or that binds a name a filter of the run reads as one of its own (see
   * {@link #bindsANameReadBefore}).
   */
  public static int lastClauseOf(final List<ClauseEntry> clauses, final int first) {
    int last = first;
    if (!isOptionalMatch(clauses.get(first))) {
      final Set<String> paths = new HashSet<>();
      while (isPlainMatchAt(clauses, last + 1) && !hasToWaitForAPath(clauses, first, last, paths)
          && !startsFromItsRows(clauses, first, last) && !bindsANameReadBefore(clauses, first, last))
        last++;
    }
    return last;
  }

  /** Whether a run of MATCH clauses of {@code clauses} ends before another MATCH clause that is not an OPTIONAL one. */
  public static boolean splitsARun(final List<ClauseEntry> clauses) {
    if (clauses != null)
      for (int i = 0; i < clauses.size(); i++)
        if (isPlainMatchAt(clauses, i)) {
          i = lastClauseOf(clauses, i);
          if (isPlainMatchAt(clauses, i + 1))
            return true;
        }
    return false;
  }

  /**
   * Whether the clause after {@code last} binds a name that the run {@code first} to {@code last} does not bind, and that a filter of the
   * run reads (#14180): it is a name of its own there, declared by the body of an EXISTS or by a pattern comprehension, and a filter of
   * one run is tested where every name it reads is bound. Yes when the names a filter reads cannot all be listed.
   */
  private static boolean bindsANameReadBefore(final List<ClauseEntry> clauses, final int first, final int last) {
    final Set<String> added = variablesOf(List.of(clauses.get(last + 1).<MatchClause>getTypedClause()));
    for (int i = first; i <= last; i++)
      added.removeAll(variablesOf(List.of(clauses.get(i).<MatchClause>getTypedClause())));
    if (added.isEmpty())
      return false;
    for (int i = first; i <= last; i++) {
      final MatchClause match = clauses.get(i).getTypedClause();
      final WhereClause where = match.getWhereClause();
      if (where != null && where.getConditionExpression() != null
          && CypherReferencedVariables.freeOf(where.getConditionExpression()).referencesAny(added))
        return true;
      if (match.hasPathPatterns())
        for (final PathPattern path : match.getPathPatterns())
          if (CypherReferencedVariables.of(path).referencesAny(added))
            return true;
    }
    return false;
  }

  /**
   * Whether the clause after {@code last} is planned from the rows of the run {@code first} to {@code last} (#15593): it names a
   * relationship of the run, which the rows hold then, one of the two binds a name of the other anew, or it has a pattern of several
   * nodes that no node joins to the run, which is joined onto the rows. A later clause may join the two: they are one pattern then,
   * and one run.
   */
  private static boolean startsFromItsRows(final List<ClauseEntry> clauses, final int first, final int last) {
    final Set<String> relationships = new HashSet<>();
    for (int i = first; i <= last; i++)
      relationships.addAll(fixedRelationshipsOf(clauses.get(i).getTypedClause()));
    if (!Collections.disjoint(relationships, fixedRelationshipsOf(clauses.get(last + 1).getTypedClause())))
      return true;

    final MatchClause next = clauses.get(last + 1).getTypedClause();
    final List<MatchClause> run = new ArrayList<>(last - first + 1);
    for (int i = first; i <= last; i++)
      run.add(clauses.get(i).getTypedClause());
    if (!Collections.disjoint(namesBoundAnewBy(List.of(next)), variablesOf(run))
        || !Collections.disjoint(namesBoundAnewBy(run), variablesOf(List.of(next))))
      return true;
    if (!next.hasPathPatterns() || next.getPathPatterns().stream().allMatch(PathPattern::isSingleNode))
      return false;
    final Set<String> joined = new HashSet<>();
    final List<Set<String>> apart = new ArrayList<>();
    for (int i = first; i == first || isPlainMatchAt(clauses, i); i++) {
      final MatchClause match = clauses.get(i).getTypedClause();
      if (match.hasPathPatterns())
        for (final PathPattern pattern : match.getPathPatterns())
          if (i <= last)
            joined.addAll(CypherExecutionPlanner.pathVariables(pattern));
          else
            apart.add(CypherExecutionPlanner.pathVariables(pattern));
    }
    for (boolean grown = true; grown; ) {
      grown = false;
      for (int i = apart.size() - 1; i >= 0; i--)
        if (!Collections.disjoint(joined, apart.get(i))) {
          joined.addAll(apart.remove(i));
          grown = true;
        }
    }
    for (final PathPattern pattern : next.getPathPatterns())
      if (!pattern.isSingleNode() && Collections.disjoint(joined, CypherExecutionPlanner.pathVariables(pattern)))
        return true;
    return false;
  }

  /** The names of the fixed-length relationships of {@code match}: one that walks many binds a list, which its operator compares. */
  private static Set<String> fixedRelationshipsOf(final MatchClause match) {
    final Set<String> names = new HashSet<>();
    if (match.hasPathPatterns())
      for (final PathPattern path : match.getPathPatterns())
        for (final RelationshipPattern relationship : path.getRelationships())
          if (relationship.getVariable() != null && !relationship.isVariableLength())
            names.add(relationship.getVariable());
    return names;
  }

  /**
   * The names that {@code matches} bind whatever the rows before them hold under these names: the variables inside a quantified group,
   * and the relationships of a shortest path (#15593).
   */
  private static Set<String> namesBoundAnewBy(final List<MatchClause> matches) {
    final Set<String> names = namesOfTheGroupsOf(matches);
    for (final MatchClause match : matches)
      if (match.hasPathPatterns())
        for (final PathPattern path : match.getPathPatterns())
          for (final RelationshipPattern relationship : path.getRelationships())
            if (path instanceof ShortestPathPattern)
              names.addAll(relationship.getBoundNames());
    return names;
  }

  private static Set<String> namesOfTheGroupsOf(final List<MatchClause> matches) {
    final Set<String> names = new HashSet<>();
    for (final MatchClause match : matches)
      if (match.hasPathPatterns())
        for (final PathPattern path : match.getPathPatterns())
          for (final RelationshipPattern relationship : path.getRelationships())
            if (relationship instanceof QuantifiedPathPattern)
              names.addAll(relationship.getBoundNames());
    return names;
  }

  private static boolean isPlainMatchAt(final List<ClauseEntry> clauses, final int index) {
    return index < clauses.size() && clauses.get(index).getType() == ClauseEntry.ClauseType.MATCH && !isOptionalMatch(clauses.get(index));
  }

  /**
   * Whether the clause after {@code index} has to wait for a path the run assembles (#15593): the WHERE of the clause at {@code index}
   * reads one or its pattern is checked by one ({@code ACYCLIC}), so that rows are dropped before the next clause, or the pattern of
   * the next clause reads one, or its WHERE joins one to a pattern that shares no node with it.
   *
   * @param paths the assembled paths of the clauses of the run before {@code index}, to which its own are added
   */
  private static boolean hasToWaitForAPath(final List<ClauseEntry> clauses, final int first, final int index,
      final Set<String> paths) {
    final MatchClause match = clauses.get(index).getTypedClause();
    if (match.hasPathPatterns())
      for (final PathPattern path : match.getPathPatterns())
        if (isAnAssembledPath(path)) {
          if (path.needsAcyclicPathCheck())
            return true;
          paths.add(path.getPathVariable());
        }
    if (paths.isEmpty())
      return false;

    final WhereClause where = match.getWhereClause();
    if (where != null && where.getConditionExpression() != null
        && CypherReferencedVariables.freeOf(where.getConditionExpression()).referencesAny(paths))
      return true;
    final MatchClause next = clauses.get(index + 1).getTypedClause();
    if (next.hasPathPatterns())
      for (final PathPattern path : next.getPathPatterns())
        if (CypherReferencedVariables.of(path).referencesAny(paths))
          return true;

    final List<MatchClause> run = new ArrayList<>(index - first + 2);
    for (int i = first; i <= index + 1; i++)
      run.add(clauses.get(i).getTypedClause());
    return joinsOnAPath(run);
  }

  /**
   * Whether a filter of {@code matches} reads a named path the plan assembles together with a pattern no node joins to it (#15593): a
   * conjunct of a WHERE, or the property map of a node.
   */
  static boolean joinsOnAPath(final List<MatchClause> matches) {
    final List<PathPattern> patterns = new ArrayList<>();
    boolean anyPath = false;
    for (final MatchClause match : matches)
      if (match.hasPathPatterns())
        for (final PathPattern pattern : match.getPathPatterns()) {
          patterns.add(pattern);
          anyPath |= isAnAssembledPath(pattern);
        }
    if (!anyPath || patterns.size() < 2)
      return false;

    // The nodes of the patterns joined to each other, one set for each group of them
    final List<Set<String>> groups = new ArrayList<>();
    for (final PathPattern pattern : patterns) {
      final Set<String> joined = CypherExecutionPlanner.pathVariables(pattern);
      for (int i = groups.size() - 1; i >= 0; i--)
        if (!Collections.disjoint(groups.get(i), joined))
          joined.addAll(groups.remove(i));
      groups.add(joined);
    }

    for (final PathPattern path : patterns) {
      if (!isAnAssembledPath(path))
        continue;
      final Set<String> itsGroup = groupOf(path, groups);
      final Set<String> pathName = Set.of(path.getPathVariable());
      final Set<String> otherNames = new HashSet<>();
      for (final PathPattern other : patterns)
        if (other != path && (itsGroup == null || groupOf(other, groups) != itsGroup)) {
          CypherExecutionPlanner.addNamesOf(other, otherNames);
          for (final NodePattern node : other.getNodes())
            if (node.hasProperties())
              for (final Object value : node.getProperties().values())
                if (value instanceof Expression expression && CypherReferencedVariables.of(expression).referencesAny(pathName))
                  return true;
        }
      if (otherNames.isEmpty())
        continue;
      for (final MatchClause match : matches)
        if (match.getWhereClause() != null && match.getWhereClause().getConditionExpression() != null)
          for (final BooleanExpression conjunct : WhereClause.conjuncts(match.getWhereClause().getConditionExpression())) {
            final CypherReferencedVariables reads = CypherReferencedVariables.freeOf(conjunct);
            if (reads.referencesAny(pathName) && reads.referencesAny(otherNames))
              return true;
          }
    }
    return false;
  }

  /** The group of the patterns joined to {@code pattern}; null for one without a named node, which nothing joins. */
  private static Set<String> groupOf(final PathPattern pattern, final List<Set<String>> groups) {
    final Set<String> nodes = CypherExecutionPlanner.pathVariables(pattern);
    for (final Set<String> group : groups)
      if (!Collections.disjoint(group, nodes))
        return group;
    return null;
  }

  private static boolean isAnAssembledPath(final PathPattern pattern) {
    return pattern.hasPathVariable() && !(pattern instanceof ShortestPathPattern) && LogicalPlan.isAssembled(pattern);
  }

  private static boolean isOptionalMatch(final ClauseEntry clause) {
    return clause.<MatchClause>getTypedClause().isOptional();
  }

  /** The segments of {@code statement}, in the order of its clauses; empty when it has no MATCH clause. */
  public static List<MatchSegment> of(final CypherStatement statement) {
    return of(statement, Set.of(), false, false);
  }

  /**
   * The segments of {@code body}, the body of a subquery run from a row of the enclosing statement (#15593).
   *
   * @param seedNames   the names of that row
   * @param seedsGlobal whether they are global to the body: a WITH that does not list them leaves them readable (#14315)
   */
  public static List<MatchSegment> ofBody(final CypherStatement body, final Set<String> seedNames, final boolean seedsGlobal) {
    return of(body, seedNames, seedsGlobal, true);
  }

  private static List<MatchSegment> of(final CypherStatement statement, final Set<String> seedNames, final boolean seedsGlobal,
      final boolean seeded) {
    final List<ClauseEntry> clauses = statement.getClausesInOrder();
    if (clauses == null || clauses.isEmpty()) {
      final List<MatchClause> matches = statement.getMatchClauses();
      if (matches == null || matches.isEmpty())
        return List.of();
      // Nothing tells what comes after the MATCH clauses: everything they bind counts as read
      final Set<String> bound = Collections.unmodifiableSet(variablesOf(matches));
      return List.of(new MatchSegment(0, matches.size() - 1, List.copyOf(matches), Set.of(), Set.of(), bound, true, seeded));
    }

    // What each clause reads, null when it cannot be listed
    final int size = clauses.size();
    final List<Set<String>> reads = new ArrayList<>(size);
    for (final ClauseEntry clause : clauses)
      reads.add(readsOf(clause, statement));

    final List<MatchSegment> segments = new ArrayList<>();
    Set<String> scope = new LinkedHashSet<>(seedNames);
    boolean knowsScope = true;
    int i = 0;
    while (i < size) {
      final ClauseEntry clause = clauses.get(i);
      if (clause.getType() != ClauseEntry.ClauseType.MATCH) {
        knowsScope &= addColumnsOf(clause, scope);
        scope = scopeAfter(clause, scope);
        if (seedsGlobal)
          scope.addAll(seedNames);
        ++i;
        continue;
      }

      final int first = i;
      final List<MatchClause> matches = new ArrayList<>();
      final int last = lastClauseOf(clauses, first);
      while (i <= last)
        matches.add(clauses.get(i++).getTypedClause());

      final Set<String> boundNodes = new LinkedHashSet<>();
      for (final MatchClause match : matches)
        if (match.hasPathPatterns())
          for (final PathPattern path : match.getPathPatterns())
            for (final NodePattern node : path.getNodes())
              if (node.getVariable() != null && scope.contains(node.getVariable()))
                boundNodes.add(node.getVariable());

      final Set<String> boundNames = new LinkedHashSet<>(scope);
      boundNames.removeAll(namesOfTheGroupsOf(matches));
      if ((seeded || first > 0) && readsTheLineOfACsv(clauses, first, last)) {
        // A function of the row that names no variable of it: under these names a filter waits for the row
        boundNames.add(LoadCSVRowContext.LINE_NUMBER);
        boundNames.add(LoadCSVRowContext.FILE);
      }
      scope.addAll(variablesOf(matches));
      final Set<String> readLater = readLater(reads, last + 1, scope);
      if (matches.getFirst().isOptional() && (seeded || first > 0)) {
        // The step of the clause reads the number on every row the plan makes
        boundNames.add(InputRows.ROW_NUMBER);
        readLater.add(InputRows.ROW_NUMBER);
      }
      segments.add(new MatchSegment(first, last, List.copyOf(matches), Collections.unmodifiableSet(boundNodes),
          Collections.unmodifiableSet(boundNames), Collections.unmodifiableSet(readLater), knowsScope, seeded));
    }
    return segments;
  }

  private static boolean readsTheLineOfACsv(final List<ClauseEntry> clauses, final int first, final int last) {
    for (int i = first; i <= last; i++)
      if (LoadCSVRowContext.isReadBy(clauses.get(i)))
        return true;
    return false;
  }

  /** The names of {@code held} that a clause from {@code from} on may read: all of them when one of the clauses cannot tell. */
  private static Set<String> readLater(final List<Set<String>> reads, final int from, final Set<String> held) {
    final Set<String> read = new LinkedHashSet<>();
    for (int k = from; k < reads.size(); k++) {
      final Set<String> clauseReads = reads.get(k);
      if (clauseReads == null)
        return new LinkedHashSet<>(held);
      for (final String name : clauseReads)
        if (held.contains(name))
          read.add(name);
    }
    return read;
  }

  /** The names the row holds after {@code clause}, those of a CALL aside ({@link #addColumnsOf}). */
  private static Set<String> scopeAfter(final ClauseEntry clause, final Set<String> scope) {
    switch (clause.getType()) {
    case UNWIND -> scope.add(clause.<UnwindClause>getTypedClause().getVariable());
    case CREATE -> addVariablesOf(clause.<CreateClause>getTypedClause().getPathPatterns(), scope);
    case MERGE -> addVariablesOf(List.of(clause.<MergeClause>getTypedClause().getPathPattern()), scope);
    case LOAD_CSV -> scope.add(clause.<LoadCSVClause>getTypedClause().getVariable());
    case WITH -> {
      final WithClause with = clause.getTypedClause();
      boolean star = false;
      final Set<String> projected = new LinkedHashSet<>();
      for (final ReturnClause.ReturnItem item : with.getItems())
        if (item.isStar())
          star = true;
        else
          projected.add(item.getOutputName());
      if (!star)
        return projected;
      scope.addAll(projected);
    }
    default -> {
    }
    }
    return scope;
  }

  /**
   * Adds the names a CALL adds to its input rows to {@code scope} (#15593), none for any other clause: the columns of the YIELD, those
   * a procedure declares for a YIELD * or for none, those the body of a subquery returns, and the variable of a REPORT STATUS.
   *
   * @return false when only the run knows them all; those known before it are added
   */
  public static boolean addColumnsOf(final ClauseEntry clause, final Set<String> scope) {
    if (clause.getType() == ClauseEntry.ClauseType.CALL) {
      final CallClause call = clause.getTypedClause();
      if (call.hasYield() && !call.isYieldAll()) {
        for (final CallClause.YieldItem item : call.getYieldItems())
          scope.add(item.getOutputName());
        return true;
      }
      final CypherProcedure procedure = call.resolveProcedure();
      if (procedure == null || procedure.getYieldFields() == null)
        return false;
      scope.addAll(procedure.getYieldFields());
      return true;
    }
    if (clause.getType() == ClauseEntry.ClauseType.SUBQUERY) {
      final SubqueryClause subquery = clause.getTypedClause();
      if (subquery.getReportStatusVariable() != null)
        scope.add(subquery.getReportStatusVariable());
      final CypherStatement body = subquery.getInnerStatement();
      final ReturnClause returnClause = body.getReturnClause();
      if (returnClause == null)
        return true;
      final List<String> returned = ReturnScope.namesOnTheRows(body, returnClause);
      if (returned != null) {
        scope.addAll(returned);
        return true;
      }
      for (final ReturnClause.ReturnItem item : returnClause.getReturnItems())
        if (!item.isStar())
          scope.add(item.getOutputName());
      return false;
    }
    return true;
  }

  /**
   * The names {@code clause} may read, a superset of them, or null when they cannot be listed: a star that is returned or
   * compared by a DISTINCT, a body that imports every name, a write, one of a CALL too, or an
   * expression {@link CypherReferencedVariables} does not model.
   */
  private static Set<String> readsOf(final ClauseEntry clause, final CypherStatement statement) {
    final Set<String> names = new LinkedHashSet<>();
    final boolean known = switch (clause.getType()) {
      case MATCH -> {
        final MatchClause match = clause.getTypedClause();
        boolean complete = true;
        if (match.hasPathPatterns())
          for (final PathPattern path : match.getPathPatterns())
            complete &= add(names, CypherReferencedVariables.of(path));
        yield complete && addWhere(names, match.getWhereClause());
      }
      case UNWIND -> add(names, clause.<UnwindClause>getTypedClause().getListExpression());
      case WITH -> {
        final WithClause with = clause.getTypedClause();
        boolean complete = true;
        // A star forwards the row and reads nothing of it, unless DISTINCT compares the rows it forwards: every name counts then.
        // The star of an aggregating WITH is gone by now, the parser wrote its grouping keys out
        for (final ReturnClause.ReturnItem item : with.getItems())
          if (!item.isStar())
            complete &= add(names, item.getExpression());
          else if (with.isDistinct())
            complete = false;
        yield complete && addWhere(names, with.getWhereClause()) && addOrderBy(names, with.getOrderByClause())
            && addOptional(names, with.getSkip()) && addOptional(names, with.getLimit());
      }
      case RETURN -> {
        final ReturnClause returnClause = clause.getTypedClause();
        if (returnClause == null || returnClause.hasStar())
          yield false;
        boolean complete = true;
        for (final ReturnClause.ReturnItem item : returnClause.getReturnItems())
          complete &= add(names, item.getExpression());
        yield complete && addOrderBy(names, statement.getOrderByClause()) && addOptional(names, statement.getSkip())
            && addOptional(names, statement.getLimit());
      }
      case CALL -> {
        final CallClause call = clause.getTypedClause();
        boolean complete = !SimpleCypherStatement.isWriteProcedureCall(call);
        for (final Expression argument : call.getArguments())
          complete &= add(names, argument);
        if (call.getFilter() != null)
          complete &= add(names, CypherReferencedVariables.of(call.getFilter()));
        yield complete && addWhere(names, call.getYieldWhere());
      }
      case SUBQUERY -> {
        final SubqueryClause subquery = clause.getTypedClause();
        // null when the body imports every name
        final Set<String> imported = SubqueryStep.computeImportedVariables(subquery);
        if (imported != null)
          names.addAll(imported);
        yield imported != null && subquery.getInnerStatement().isReadOnly();
      }
      case FINISH -> true;
      default -> false;
    };
    return known ? names : null;
  }

  private static boolean add(final Set<String> names, final CypherReferencedVariables read) {
    if (!read.isComplete())
      return false;
    names.addAll(read.getNames());
    return true;
  }

  private static boolean add(final Set<String> names, final Expression expression) {
    return add(names, CypherReferencedVariables.of(expression));
  }

  private static boolean addOptional(final Set<String> names, final Expression expression) {
    return expression == null || add(names, expression);
  }

  private static boolean addWhere(final Set<String> names, final WhereClause where) {
    if (where == null || where.getConditionExpression() == null)
      return true;
    final BooleanExpression condition = where.getConditionExpression();
    return add(names, CypherReferencedVariables.of(condition));
  }

  private static boolean addOrderBy(final Set<String> names, final OrderByClause orderBy) {
    if (orderBy == null)
      return true;
    for (final OrderByClause.OrderByItem item : orderBy.getItems())
      if (item.getExpressionAST() == null || !add(names, item.getExpressionAST()))
        return false;
    return true;
  }

  /** Every name the patterns of {@code matches} bind: their nodes, relationships and paths. */
  public static Set<String> variablesOf(final List<MatchClause> matches) {
    final Set<String> variables = new LinkedHashSet<>();
    for (final MatchClause match : matches)
      if (match.hasPathPatterns())
        addVariablesOf(match.getPathPatterns(), variables);
    return variables;
  }

  private static void addVariablesOf(final List<PathPattern> paths, final Set<String> variables) {
    if (paths == null)
      return;
    for (final PathPattern path : paths) {
      if (path.hasPathVariable())
        variables.add(path.getPathVariable());
      for (final NodePattern node : path.getNodes())
        if (node.getVariable() != null)
          variables.add(node.getVariable());
      for (final RelationshipPattern relationship : path.getRelationships())
        variables.addAll(relationship.getBoundNames());
    }
  }
}
