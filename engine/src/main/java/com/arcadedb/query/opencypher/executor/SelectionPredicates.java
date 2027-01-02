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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.MergeClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.ReturnClause;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.ast.WhereClause;
import com.arcadedb.query.opencypher.ast.WithClause;
import com.arcadedb.query.opencypher.parser.ReturnScope;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.utility.LongRangeList;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

/**
 * The predicates that selected the records a row binds, as they stand at one clause of a statement: the inline property maps and
 * the WHERE of the MATCH clauses that bound them, the inline property maps of the pattern a MERGE matched, and the WHERE of a later
 * WITH, carried through every WITH that passes the variables they read on, under their own name or another one (issues #11818,
 * #12593).
 * <p>
 * A stand-alone SET reloads its target to the latest committed version before writing it (issue #5227), so a commit that landed
 * between the MATCH that read the record and the SET is built upon rather than overwritten; so do a REMOVE, a MERGE action and a
 * label write. The predicates were decided on the record as read, though, and that commit may have changed what they read: both
 * {@code MATCH (r {k: $k}) WHERE r.claimed IS NULL SET r.claimed = $me} of two concurrent transactions claimed the record.
 * {@link #requireStillSelected} evaluates them again on the reloaded record, and refuses the write as a retryable conflict when one
 * no longer holds: the retry runs the statement against the new state.
 * <p>
 * The write of a body (a {@code FOREACH}, a {@code CALL { }}) is checked against the predicates of the enclosing statement too: a
 * body is planned with the predicates in force where it starts ({@link #inBody}), and its own clauses add theirs
 * ({@link #nestedBefore}).
 * <p>
 * Kept is only what can be evaluated again against the row the write receives: the predicates of an OPTIONAL MATCH select no row,
 * a predicate that reads a variable a WITH drops or computes cannot be evaluated against that row any more, and neither can one a
 * body cannot see (a {@code CALL} body that does not import it, a {@code FOREACH} variable that shadows it). A predicate behind a
 * WITH that renames a variable it reads is evaluated against the row with that variable bound under the name the predicate reads.
 * The names a later clause bound are hidden from it: the body of an {@code EXISTS { }} that declares one was matched without it
 * (issue #16413).
 */
public final class SelectionPredicates {
  /** No predicate: the write of a statement whose predicates are not known. */
  public static final SelectionPredicates NONE = new SelectionPredicates(null, null, null, List.of(), null, false);
  private static final int LIST_ELEMENTS_LOOKED_AT = 8;
  // What a rename answers for an entry that reads a variable the WITH does not pass on: compared by identity
  private static final Map<String, String> DROPPED = Map.of("", "");

  // The names an entry was evaluated among, null when only the run knows them, and those bound since, which it must not see
  private record Scope(Set<String> bound, Set<String> later) {
    private Scope copy() {
      return new Scope(bound, new HashSet<>(later));
    }

    private void bindLater(final Set<String> names) {
      if (bound != null)
        for (final String name : names)
          if (!bound.contains(name))
            later.add(name);
    }
  }

  // One entry of an inline property map, kept or dropped on its own: a WITH that drops a variable one value reads leaves the other
  // entries in force. reads: the variables the value reads, which select the record of the variable as much as it does. names: the
  // name the row binds now for each name the entry reads that a WITH renamed since (empty while none was). clauses, position:
  // the clause that added the entry, by its place in the clauses of its statement or body
  private record InlineMap(String variable, Map<String, Object> properties, Set<String> reads, Map<String, String> names,
                           List<ClauseEntry> clauses, int position, Scope scope) {
    private InlineMap inBody() {
      return new InlineMap(variable, properties, reads, names, clauses, position, scope.copy());
    }

    private boolean readsAnotherRecord() {
      return !reads.isEmpty();
    }
  }

  private record Condition(BooleanExpression expression, Set<String> variables, Map<String, String> names, List<ClauseEntry> clauses,
                           int position, Scope scope) {
    private Condition inBody() {
      return new Condition(expression, variables, names, clauses, position, scope.copy());
    }

    private boolean readsAnotherRecord() {
      return variables.size() > 1;
    }
  }

  // The predicates in force where the clauses below start, for the clauses of a body; null for the clauses of a statement
  private final SelectionPredicates enclosing;
  // The names of the enclosing predicates a body can see: those a CALL imports (null: all of them)
  private final Set<String>         visible;
  // The name a body binds for itself over an enclosing one: the variable of a FOREACH (null: none)
  private final String              hidden;
  private final List<ClauseEntry>   clauses;
  private final Object              clause;
  // Whether the predicates the clause itself adds are in force: those of the pattern of a MERGE, for its own actions
  private final boolean             inclusive;
  // Collected on the first write, so planning pays nothing for them. Not thread-safe, like the step that holds this: it applies its rows
  // one at a time
  private       List<InlineMap>     inlineMaps;
  private       List<Condition>     conditions;
  // The names bound where the clause starts, collected with them; null when only the run knows them
  private       Set<String>         bound;
  // The place of the clause in the clauses, -1 until asked for, and those of positionsReadingRecords(), null until asked for
  private       int                 writePosition = -1;
  private       int[]               positionsReadingRecords;

  private SelectionPredicates(final SelectionPredicates enclosing, final Set<String> visible, final String hidden,
      final List<ClauseEntry> clauses, final Object clause, final boolean inclusive) {
    this.enclosing = enclosing;
    this.visible = visible;
    this.hidden = hidden;
    this.clauses = clauses;
    this.clause = clause;
    this.inclusive = inclusive;
    if (enclosing == null && clauses.isEmpty()) {
      // NONE is shared by every step: nothing is ever collected into it
      inlineMaps = List.of();
      conditions = List.of();
    }
  }

  /**
   * The predicates in force at {@code clause}: those of the clauses of {@code clauses} before it.
   *
   * @param clauses the clauses of the statement, in order
   * @param clause  the clause (not its entry) the predicates are wanted at, found by identity
   */
  public static SelectionPredicates before(final List<ClauseEntry> clauses, final Object clause) {
    return clauses == null ? NONE : new SelectionPredicates(null, null, null, clauses, clause, false);
  }

  /**
   * The predicates in force at the actions of {@code merge}: those of the clauses before it and those of its own pattern, which
   * selected the record an {@code ON MATCH SET} writes.
   */
  public static SelectionPredicates through(final List<ClauseEntry> clauses, final MergeClause merge) {
    return clauses == null ? NONE : new SelectionPredicates(null, null, null, clauses, merge, true);
  }

  /**
   * The predicates of this statement in force where a body planned on its own starts: a {@code CALL { }} body that sees only the
   * outer variables of {@code visible}, or a {@code FOREACH} body that binds {@code hidden} over an outer variable of that name.
   *
   * @param visible the outer variables the body sees, null for all of them
   * @param hidden  the variable the body binds for itself, null for none
   */
  public SelectionPredicates inBody(final Set<String> visible, final String hidden) {
    if (this == NONE)
      return NONE;
    return new SelectionPredicates(this, visible, hidden, List.of(), null, false);
  }

  /** {@link #before}, for a clause of a body whose enclosing predicates are these ({@link #inBody}). */
  public SelectionPredicates nestedBefore(final List<ClauseEntry> bodyClauses, final Object bodyClause) {
    return new SelectionPredicates(this, null, null, bodyClauses != null ? bodyClauses : List.of(), bodyClause, false);
  }

  /** {@link #through}, for a MERGE of a body whose enclosing predicates are these ({@link #inBody}). */
  public SelectionPredicates nestedThrough(final List<ClauseEntry> bodyClauses, final MergeClause merge) {
    return new SelectionPredicates(this, null, null, bodyClauses != null ? bodyClauses : List.of(), merge, true);
  }

  /**
   * Refuses, with a retryable {@link ConcurrentModificationException}, the write of the record {@code rid}, which was reloaded with
   * content a concurrent commit changed since the row read it, when a predicate that reads the record (through any
   * variable of {@code row} bound to it) no longer holds on {@code row}, which binds the reloaded record already. A predicate that
   * also reads other variables reads them as the row holds them and, when it does not hold on those, as they were matched, before
   * the statement wrote them (issue #16158): what an earlier row wrote never unselects this one. A predicate is evaluated again as it was
   * the first time, so a function with side effects runs once more, or twice.
   */
  public void requireStillSelected(final RID rid, final Result row, final CommandContext context) {
    if (!holdFor(rid, row, context))
      throw new ConcurrentModificationException("Record " + rid + " was modified by a concurrent transaction after the statement "
          + "selected it, and no longer satisfies the predicates that selected it. Please retry the operation");
  }

  /**
   * Called before a clause writes anything for {@code row}: from here on the statement keeps what it needs to tell its own writes from
   * those of a concurrent commit, when one of the predicates reads two records of the row (issue #16158).
   */
  public MatchedContent beforeWrites(final Result row, final CommandContext context) {
    final MatchedContent matched = MatchedContent.of(context);
    if (!matched.isStarted() && readsSeveralRecords(row))
      matched.start();
    return matched;
  }

  /** @param row the row about to be written, null when it does not bind every variable the predicates read */
  private boolean readsSeveralRecords(final Result row) {
    // A body can write a record that only a predicate it does not see reads, and the row of a CALL body binds what it imports
    if (enclosing != null && enclosing.readsSeveralRecords(visible == null ? row : null))
      return true;
    collectIfNeeded();
    for (final InlineMap inlineMap : inlineMaps)
      if (inlineMap.readsAnotherRecord() && countRecords(row, inlineMap.names(), inlineMap.reads()) > 0)
        return true;
    for (final Condition condition : conditions)
      if (condition.readsAnotherRecord() && countRecords(row, condition.names(), condition.variables()) > 1)
        return true;
    return false;
  }

  /** How many of {@code variables} the row binds to a record, or to a path or a list of them: all of them when it is not known. */
  private static int countRecords(final Result row, final Map<String, String> names, final Set<String> variables) {
    if (row == null)
      return variables.size();
    int records = 0;
    for (final String variable : variables)
      if (holdsRecord(row.getProperty(current(names, variable))))
        records++;
    return records;
  }

  /**
   * Only the first elements of a list are looked at, as it can be long and is asked for at every row: a record past them is missed when
   * nothing else tells the predicate reads two records, and the predicate is then evaluated on what that record holds now.
   */
  private static boolean holdsRecord(final Object value) {
    if (value instanceof Document || value instanceof RID || value instanceof TraversalPath)
      return true;
    if (value instanceof List<?> list && !(list instanceof LongRangeList)) {
      final int limit = Math.min(list.size(), LIST_ELEMENTS_LOOKED_AT);
      for (int i = 0; i < limit; i++)
        if (holdsRecord(list.get(i)))
          return true;
    }
    if (value instanceof Map<?, ?> map)
      for (final Object element : map.values())
        if (holdsRecord(element))
          return true;
    return false;
  }

  SelectionPredicates enclosing() {
    return enclosing;
  }

  Object clause() {
    return clause;
  }

  List<ClauseEntry> clauses() {
    return clauses;
  }

  /**
   * The places in {@link #clauses()} of those that matched the rows of this one with a predicate that reads two records, those of the
   * enclosing statement left out.
   */
  int[] positionsReadingRecords() {
    if (positionsReadingRecords == null) {
      collectIfNeeded();
      final BitSet positions = new BitSet();
      for (final InlineMap inlineMap : inlineMaps)
        if (inlineMap.clauses() == clauses && inlineMap.readsAnotherRecord())
          positions.set(inlineMap.position());
      for (final Condition condition : conditions)
        if (condition.clauses() == clauses && condition.readsAnotherRecord())
          positions.set(condition.position());
      positionsReadingRecords = positions.stream().toArray();
    }
    return positionsReadingRecords;
  }

  /**
   * Whether the clause these predicates are in force at writes after the one at {@code position} of {@code statement} has matched: it
   * is a later clause of it, an action of that very MERGE, or one of a body inside a later clause, or it is not in {@code statement}
   * at all.
   */
  boolean writesAfter(final List<ClauseEntry> statement, final int position) {
    for (SelectionPredicates level = this; level != null; level = level.enclosing)
      if (level.clauses == statement && level.clause != null) // NOPMD: the very list of that statement, as the entries keep it
        return level.inclusive ? level.position() >= position : level.position() > position;
    return true;
  }

  private int position() {
    if (writePosition < 0) {
      writePosition = clauses.size();
      for (int i = 0; i < clauses.size(); i++)
        if (clauses.get(i).getClause() == clause) { // NOPMD: the clause itself, as collectIfNeeded() finds it
          writePosition = i;
          break;
        }
    }
    return writePosition;
  }

  private boolean holdFor(final RID rid, final Result row, final CommandContext context) {
    collectIfNeeded();
    for (final InlineMap inlineMap : inlineMaps) {
      final String variable = current(inlineMap.names(), inlineMap.variable());
      // A map of another variable whose values read the record no longer selects that variable's record either
      if (boundTo(rid, row, variable) == null && !readsRecord(rid, row, inlineMap.names(), inlineMap.reads()))
        continue;
      if (!matches(inlineMap, row, context)) {
        final Result matched = asMatched(rid, row, inlineMap.names(), inlineMap.reads(), variable, inlineMap.clauses(),
            inlineMap.position(), context);
        if (matched == row || !matches(inlineMap, matched, context))
          return false;
      }
    }
    for (final Condition condition : conditions)
      if (readsRecord(rid, row, condition.names(), condition.variables()) && !condition.expression()
          .evaluate(rowFor(condition.names(), condition.scope(), row), context)) {
        final Result matched = asMatched(rid, row, condition.names(), condition.variables(), null, condition.clauses(),
            condition.position(), context);
        if (matched == row || !condition.expression().evaluate(rowFor(condition.names(), condition.scope(), matched), context))
          return false;
      }
    return true;
  }

  private static boolean matches(final InlineMap inlineMap, final Result row, final CommandContext context) {
    final Document record = InlineProperties.boundRecord(row.getProperty(current(inlineMap.names(), inlineMap.variable())));
    return record == null || InlineProperties.matches(record, inlineMap.properties(),
        rowFor(inlineMap.names(), inlineMap.scope(), row), context);
  }

  /**
   * {@code row} with every record an entry reads, but {@code rid}, as the clause that added the entry matched it (issue #16158).
   *
   * @param variable the variable the entry selects by the name the row binds, null when it reads only {@code reads}
   * @param clauses  the clauses the entry comes from, {@code position} the place of its own among them
   *
   * @return {@code row} itself when the statement is not known to have written one of them since
   */
  private Result asMatched(final RID rid, final Result row, final Map<String, String> names, final Set<String> reads,
      final String variable, final List<ClauseEntry> clauses, final int position, final CommandContext context) {
    final MatchedContent content = MatchedContent.of(context);
    final boolean ofCurrentRow = inclusive && clauses == this.clauses && position == position();
    final UnaryOperator<Document> before = record -> rid.equals(record.getIdentity()) ? record :
        content.asMatched(record, clauses, position, ofCurrentRow);
    ResultInternal view = variable != null ? replaced(row, null, variable, before) : null;
    for (final String name : reads)
      view = replaced(row, view, current(names, name), before);
    return view != null ? view : row;
  }

  private static ResultInternal replaced(final Result row, final ResultInternal view, final String name,
      final UnaryOperator<Document> replacement) {
    final Object value = row.getProperty(name);
    final Object matched = RowAliases.liveValue(value, replacement);
    if (matched == value) // NOPMD: liveValue answers the value itself, by identity, when nothing in it was replaced
      return view;
    final ResultInternal answer = view != null ? view : copyOf(row);
    answer.setProperty(name, matched);
    return answer;
  }

  private static ResultInternal copyOf(final Result row) {
    return copyWithout(Set.of(), row);
  }

  private static ResultInternal copyWithout(final Set<String> hidden, final Result row) {
    final ResultInternal copy = new ResultInternal();
    for (final String property : row.getPropertyNames())
      if (!hidden.contains(property))
        copy.setProperty(property, row.getProperty(property));
    return copy;
  }

  private void collectIfNeeded() {
    if (inlineMaps != null)
      return;
    final List<InlineMap> collectedMaps = new ArrayList<>();
    final List<Condition> collectedConditions = new ArrayList<>();
    Set<String> scope = new HashSet<>();
    if (enclosing != null) {
      enclosing.collectIfNeeded();
      scope = enclosing.bound != null ? new HashSet<>(enclosing.bound) : null;
      if (scope != null && visible != null)
        scope.retainAll(visible);
      for (final InlineMap inlineMap : enclosing.inlineMaps)
        if (inScope(inlineMap.names(), inlineMap.variable()) && inScope(inlineMap.names(), inlineMap.reads()))
          collectedMaps.add(inlineMap.inBody());
      for (final Condition condition : enclosing.conditions)
        if (inScope(condition.names(), condition.variables()))
          collectedConditions.add(condition.inBody());
      if (hidden != null) {
        bindLater(Set.of(hidden), collectedMaps, collectedConditions);
        if (scope != null)
          scope.add(hidden);
      }
    }
    for (int i = 0; i < clauses.size(); i++) {
      final ClauseEntry entry = clauses.get(i);
      final boolean last = entry.getClause() == clause;
      if (last && !inclusive)
        break;
      final Set<String> boundHere = new HashSet<>();
      if (!ReturnScope.bind(entry, boundHere) || scope != null && !ReturnScope.bind(entry, scope))
        scope = null;
      bindLater(boundHere, collectedMaps, collectedConditions);
      final Scope evaluatedIn = new Scope(scope != null ? Set.copyOf(scope) : null, new HashSet<>());
      switch (entry.getType()) {
      case MATCH -> {
        final MatchClause match = entry.getTypedClause();
        if (!match.isOptional()) {
          for (final PathPattern path : match.getPathPatterns())
            addPattern(path, collectedMaps, i, evaluatedIn);
          addConditions(match.getWhereClause(), collectedConditions, i, evaluatedIn);
        }
      }
      case MERGE -> {
        // The pattern a MERGE matched selected the record it binds, as a MATCH does. A record the MERGE created is the
        // transaction's own copy, which no write checks again
        final MergeClause merge = entry.getTypedClause();
        addPattern(merge.getPathPattern(), collectedMaps, i, evaluatedIn);
      }
      case WITH -> {
        final WithClause with = entry.getTypedClause();
        passOn(with, collectedMaps, collectedConditions);
        addConditions(with.getWhereClause(), collectedConditions, i, evaluatedIn);
      }
      default -> {
        // no other clause filters rows or rebinds a variable
      }
      }
      if (last)
        break;
    }
    bound = scope;
    inlineMaps = collectedMaps;
    conditions = collectedConditions;
  }

  private static void bindLater(final Set<String> names, final List<InlineMap> inlineMaps, final List<Condition> conditions) {
    for (final InlineMap inlineMap : inlineMaps)
      inlineMap.scope().bindLater(names);
    for (final Condition condition : conditions)
      condition.scope().bindLater(names);
  }

  private boolean inScope(final Map<String, String> names, final String name) {
    final String now = current(names, name);
    return !now.equals(hidden) && (visible == null || visible.contains(now));
  }

  private boolean inScope(final Map<String, String> names, final Set<String> read) {
    for (final String name : read)
      if (!inScope(names, name))
        return false;
    return true;
  }

  private void addPattern(final PathPattern path, final List<InlineMap> inlineMaps, final int position, final Scope scope) {
    if (path == null)
      return;
    for (final NodePattern node : path.getNodes())
      addInlineMap(node.getVariable(), node.getProperties(), inlineMaps, position, scope);
    for (final RelationshipPattern relationship : path.getRelationships())
      // A quantified group binds lists of records, which no write target is
      if (!(relationship instanceof QuantifiedPathPattern))
        addInlineMap(relationship.getVariable(), relationship.getProperties(), inlineMaps, position, scope);
  }

  private void addInlineMap(final String variable, final Map<String, Object> properties, final List<InlineMap> inlineMaps,
      final int position, final Scope scope) {
    if (variable == null || properties == null)
      return;
    for (final Map.Entry<String, Object> entry : properties.entrySet())
      inlineMaps.add(new InlineMap(variable, Collections.singletonMap(entry.getKey(), entry.getValue()),
          entry.getValue() instanceof Expression expression ? WhereClause.collectExpressionVariables(expression) : Set.of(), Map.of(),
          clauses, position, scope));
  }

  private void addConditions(final WhereClause where, final List<Condition> conditions, final int position, final Scope scope) {
    if (where == null || where.getConditionExpression() == null)
      return;
    for (final BooleanExpression conjunct : WhereClause.conjuncts(where.getConditionExpression()))
      conditions.add(new Condition(conjunct, WhereClause.collectVariables(conjunct), Map.of(), clauses, position, scope));
  }

  /**
   * Keeps what reads only variables {@code with} passes on, under their own name or another one ({@code WITH r AS x}), and drops
   * the rest. {@code WITH *} (and a {@code LET}, which is {@code WITH *, expr AS x}) passes every variable on under its own name.
   */
  private static void passOn(final WithClause with, final List<InlineMap> inlineMaps, final List<Condition> conditions) {
    // The name each variable the WITH passes on is bound to after it: its own when the WITH passes it on under it too
    final Map<String, String> passedOn = new HashMap<>();
    for (final ReturnClause.ReturnItem item : with.getItems()) {
      if (item.isStar())
        return;
      if (item.getExpression() instanceof VariableExpression variable) {
        final String name = variable.getVariableName();
        final String alias = item.getAlias() != null ? item.getAlias() : name;
        if (alias.equals(name))
          passedOn.put(name, name);
        else
          passedOn.putIfAbsent(name, alias);
      }
    }
    for (int i = inlineMaps.size() - 1; i >= 0; i--) {
      final InlineMap inlineMap = inlineMaps.get(i);
      final Map<String, String> names = passOn(inlineMap.names(), inlineMap.variable(), inlineMap.reads(), passedOn);
      if (names == null)
        inlineMaps.remove(i);
      else if (names != inlineMap.names())
        inlineMaps.set(i, new InlineMap(inlineMap.variable(), inlineMap.properties(), inlineMap.reads(), names,
            inlineMap.clauses(), inlineMap.position(), inlineMap.scope()));
    }
    for (int i = conditions.size() - 1; i >= 0; i--) {
      final Condition condition = conditions.get(i);
      final Map<String, String> names = passOn(condition.names(), null, condition.variables(), passedOn);
      if (names == null)
        conditions.remove(i);
      else if (names != condition.names())
        conditions.set(i, new Condition(condition.expression(), condition.variables(), names, condition.clauses(), condition.position(),
            condition.scope()));
    }
  }

  /**
   * @return the names the row binds after the WITH for the names an entry reads ({@code variable}, if not null, and {@code read}):
   * {@code names} itself when none changed, null when the WITH does not pass one of them on
   */
  private static Map<String, String> passOn(final Map<String, String> names, final String variable, final Set<String> read,
      final Map<String, String> passedOn) {
    Map<String, String> renamed = null;
    if (variable != null) {
      renamed = rename(names, variable, passedOn, renamed);
      if (renamed == DROPPED)
        return null;
    }
    for (final String name : read) {
      renamed = rename(names, name, passedOn, renamed);
      if (renamed == DROPPED)
        return null;
    }
    return renamed != null ? renamed : names;
  }

  private static Map<String, String> rename(final Map<String, String> names, final String name, final Map<String, String> passedOn,
      Map<String, String> renamed) {
    final String now = current(names, name);
    final String after = passedOn.get(now);
    if (after == null)
      return DROPPED;
    if (after.equals(now))
      return renamed;
    if (renamed == null)
      renamed = new HashMap<>(names);
    if (after.equals(name))
      renamed.remove(name);
    else
      renamed.put(name, after);
    return renamed;
  }

  /** The name the row binds now for {@code name}, as an entry reads it. */
  private static String current(final Map<String, String> names, final String name) {
    if (names.isEmpty())
      return name;
    final String now = names.get(name);
    return now != null ? now : name;
  }

  /**
   * The row an entry is evaluated against: {@code row} itself while no WITH renamed what the entry reads and no later clause bound
   * another name, otherwise a copy of it that binds each renamed variable under the name the entry reads too, and no later name. Only
   * a write whose target was reloaded with other content evaluates an entry, so the copy costs nothing to the uncontended write.
   */
  private static Result rowFor(final Map<String, String> names, final Scope scope, final Result row) {
    if (names.isEmpty() && scope.later().isEmpty())
      return row;
    final ResultInternal view = copyWithout(scope.later(), row);
    for (final Map.Entry<String, String> renamed : names.entrySet())
      view.setProperty(renamed.getKey(), row.getProperty(renamed.getValue()));
    return view;
  }

  private static Document boundTo(final RID rid, final Result row, final String variable) {
    final Document record = InlineProperties.boundRecord(row.getProperty(variable));
    return record != null && rid.equals(record.getIdentity()) ? record : null;
  }

  private static boolean readsRecord(final RID rid, final Result row, final Map<String, String> names, final Set<String> variables) {
    for (final String variable : variables)
      if (boundTo(rid, row, current(names, variable)) != null)
        return true;
    return false;
  }
}
