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
package com.arcadedb.query.opencypher.executor.steps;

import com.arcadedb.database.BaseRecord;
import com.arcadedb.database.Binary;
import com.arcadedb.database.Document;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VirtualVertex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.SetClause;
import com.arcadedb.query.opencypher.executor.CreatedReadonlyRecords;
import com.arcadedb.query.opencypher.executor.CypherValues;
import com.arcadedb.query.opencypher.executor.DeletedEntityMarker;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.executor.HeldCollectionRefresher;
import com.arcadedb.query.opencypher.executor.LabelReplacements;
import com.arcadedb.query.opencypher.executor.RowAliases;
import com.arcadedb.query.opencypher.executor.SelectionPredicates;
import com.arcadedb.query.opencypher.executor.WrittenCopy;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.schema.DocumentType;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

/**
 * The single implementation of the openCypher SET clause: {@code SET n.prop = value}, {@code SET n[key] = value},
 * {@code SET n = <map|node|relationship>}, {@code SET n += <map|node|relationship>} and {@code SET n:Label}.
 * <p>
 * It is shared by {@link SetStep} (the stand-alone clause) and by {@link MergeStep} ({@code ON CREATE SET} /
 * {@code ON MATCH SET}). Both are fed by the same parser production ({@code visitSetClause}), so both see every SET
 * shape, and a second hand-maintained copy of the switch drifted from this one in both directions: the MERGE copy
 * dropped the dynamic-key and expression-target items and skipped the property-value type check (issue #6831), while
 * this one refused a node or relationship right-hand side that the MERGE copy handled (issue #6832).
 * <p>
 * The two call sites still differ on two deliberate points, hence the two factory methods:
 * <ul>
 *   <li><b>reloading the write target</b> ({@link #forSetClause}): a stand-alone SET reloads each target to its
 *       latest committed version before evaluating the right-hand side, so a concurrent commit is observed instead of
 *       being silently overwritten (issue #5227). A MERGE action first evaluates against the record it matched, and
 *       reloads only a target that evaluation shows it will write, then evaluates the right-hand sides again against
 *       the reloaded record (issue #8538). Reloading every target up front would pin the page of every matched record
 *       and reintroduce exactly the write-conflict storm the next point exists to prevent;</li>
 *   <li><b>skipping a no-op property write</b> ({@link #forMergeAction}): re-asserting an unchanged value bumps the
 *       record's MVCC version and invalidates it for every concurrent reader. A high-throughput MERGE that re-writes
 *       constant attributes on a shared vertex turns read-only matches into a conflict storm, so the write (not the
 *       statistic, which Neo4j still counts) is skipped when the value is unchanged (issue #4474).</li>
 * </ul>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class SetClauseApplier {
  // Evaluation rounds allowed beyond one per item before the clause is refused as a conflict (#8538)
  private static final int MAX_EXTRA_RELOAD_ROUNDS = 16;

  private final CommandContext      context;
  private final ExpressionEvaluator evaluator;
  private final boolean             reloadLatestTarget;
  private final boolean             skipUnchangedPropertyWrites;
  // The predicates that selected the records the clause writes, evaluated again on a target reloaded with changed content (#11818)
  private final SelectionPredicates selection;
  // The records the clause reloaded while applying the current row (#8538), reused across rows. Not thread-safe, like
  // SetStep's writtenDocs: every SetStep and MergeStep builds its own applier and applies its rows one at a time.
  private       Set<RID>            reloadedRids;
  // Lines up the records the row's lists and maps hold with what the statement wrote (issue #11754): the statement's own,
  // shared by every clause, resolved at the start of each apply()
  private       HeldCollectionRefresher heldCollections;
  // The nodes and relationships the statement created whose type has a READONLY property, resolved at the start of each apply(): null
  // when it created none (issue #14551)
  private       CreatedReadonlyRecords  createdRecords;
  // The records the current clause has written and not saved yet, in the order it first wrote them (issue #12824): each is
  // saved once, after every item of the clause has been applied, so an UPDATE trigger fires once and sees the final state.
  // Reused across rows, and not thread-safe for the same reason as reloadedRids
  private final List<MutableDocument> pendingSaves = new ArrayList<>();
  // The vertices the current clause moved to the type of a new label before the items that follow the label item were applied (issue
  // #14509): each is written without the properties the new type requires, and checked once the clause has applied every item
  private final List<MutableVertex>   movedVertices = new ArrayList<>();

  private SetClauseApplier(final CommandContext context, final ExpressionEvaluator evaluator,
      final boolean reloadLatestTarget, final boolean skipUnchangedPropertyWrites, final SelectionPredicates selection) {
    this.context = context;
    this.evaluator = evaluator;
    this.reloadLatestTarget = reloadLatestTarget;
    this.skipUnchangedPropertyWrites = skipUnchangedPropertyWrites;
    this.selection = selection;
  }

  /**
   * The stand-alone {@code SET} clause: reloads the write target to its latest committed version, and writes every
   * item unconditionally.
   */
  public static SetClauseApplier forSetClause(final CommandContext context, final ExpressionEvaluator evaluator) {
    return forSetClause(context, evaluator, SelectionPredicates.NONE);
  }

  /**
   * {@link #forSetClause(CommandContext, ExpressionEvaluator)}, refusing the write of a target that a concurrent commit changed
   * since the row read it so that one of {@code selection} no longer holds (issue #11818).
   */
  public static SetClauseApplier forSetClause(final CommandContext context, final ExpressionEvaluator evaluator,
      final SelectionPredicates selection) {
    return new SetClauseApplier(context, evaluator, true, false, selection);
  }

  /**
   * A {@code MERGE} action ({@code ON CREATE SET} / {@code ON MATCH SET}): the record is already the one this
   * transaction matched or created, and an unchanged property value is not re-written. A target reloaded with content a
   * concurrent commit changed so that one of {@code selection} no longer holds is refused, as for a SET (issue #12593).
   */
  public static SetClauseApplier forMergeAction(final CommandContext context, final ExpressionEvaluator evaluator,
      final SelectionPredicates selection) {
    return new SetClauseApplier(context, evaluator, false, true, selection);
  }

  /**
   * Applies every item of {@code setClause} to {@code result}.
   *
   * @param setClause         the clause to apply; a null or empty clause is a no-op
   * @param result            the row carrying the variables the clause writes to
   * @param writtenDocs       the latest written state per RID, so that a later write reads through an earlier one:
   *                          across the items of this clause, and - for a caller that keeps the map across rows, as
   *                          the stand-alone SET step does - across a row fanout onto the same record
   * @param labelReplacements the vertices a label write already replaced, and the machinery to perform the next one
   */
  public void apply(final SetClause setClause, final Result result, final Map<RID, MutableDocument> writtenDocs,
      final LabelReplacements labelReplacements) {
    if (setClause == null || setClause.isEmpty())
      return;

    // Pre-resolve any vertex aliases that were replaced by a label change on a prior row so that property-SET
    // operations (which go through resolveLatestDoc) observe the live vertex rather than the deleted original.
    labelReplacements.redirect(result);
    // ...and every node or relationship the row binds at what an earlier row wrote to it, not only the targets: a variable
    // the clause only reads ("SET b.bal = b.bal + a.bal") held the copy from before that write (issue #14500)
    alignAliasesWithWrittenDocs(result, writtenDocs, context);
    // ...and the records the row holds in a list or a map at what this statement wrote so far, so the right-hand sides read
    // it: an UNWIND hands the same list to every row, and the copy an earlier row lined up is not that list (issue #11754)
    heldCollections = HeldCollectionRefresher.of(context);
    heldCollections.refresh(result);
    createdRecords = CreatedReadonlyRecords.existing(context);

    final List<SetClause.SetItem> items = setClause.getItems();
    if (reloadedRids != null)
      reloadedRids.clear();

    // #13228: a plain variable target that holds no node or relationship refuses the WHOLE clause, before its first group
    // writes anything (not even in memory), and once per row rather than on every #8538 reload round. No write of the
    // clause can change what kind of value a variable of the row holds, so this is the answer every group would give.
    requirePlainTargetsAreGraphElements(items, result);

    // The items are applied in order, and each group of them sees the effect of every earlier group (issue #12832): a run of
    // consecutive property items on the same variable is one simultaneous assignment (issue #5190), and a map item, a label
    // item or a property item on another variable starts the next group. "SET a.x = a.y, a.y = a.x" swaps, while
    // "SET m.a = 5, n.l = m.a", "SET n += {b: 1}, n += {c: n.b}" and "SET n.b = 5, n:L, n.c = n.b" read the value written
    // before them. Every observed answer of the reference implementation follows this rule, which is how it plans the
    // clause: consecutive property writes on one entity in one operator, every other item in an operator of its own.
    // A value is refused (a type mismatch, a NOTNULL null, an expression target that is not an entity) before any item of ITS group is
    // written, but after the earlier groups were, exactly as between two SET clauses of one statement: the statement fails,
    // and the rollback of its transaction (its own, or the caller's that the failure leads to) undoes the earlier groups too.
    //
    // A record is saved once, after the LAST group (issue #12824, #13722): saving it at the end of each group fired its
    // BEFORE/AFTER UPDATE triggers once per group, the first time on a half-applied record. A later group reads the unsaved
    // copy an earlier one wrote through writtenDocs and the row's aliases, which is what keeps the #12832 semantics.
    try {
      int from = 0;
      // The variable the current run of property items writes: the first one a plain item of the run names
      String runVariable = items.get(0).getVariable();
      for (int i = 1; i < items.size(); i++) {
        final SetClause.SetItem item = items.get(i);
        if (continuesRun(items.get(i - 1), item, runVariable)) {
          if (runVariable == null)
            runVariable = item.getVariable();
          continue;
        }
        applyGroup(items.subList(from, i), result, writtenDocs, labelReplacements);
        // The next group reads what this one wrote, through the row's lists and maps and through a moved vertex too
        heldCollections.refresh(result);
        labelReplacements.redirect(result);
        from = i;
        runVariable = item.getVariable();
      }
      applyGroup(from == 0 ? items : items.subList(from, items.size()), result, writtenDocs, labelReplacements);
      savePending();
      requireExistenceOfMovedVertices(labelReplacements);
    } finally {
      // A refused group or save leaves nothing behind for the next row: the statement fails and its transaction rolls back
      pendingSaves.clear();
      movedVertices.clear();
    }

    // The row's own aliases follow each write as it lands (RowAliases.propagateUpdate); a node the row holds in a list or
    // a map, such as the collect() the target was read from, follows it here, once per row (issue #11754). A label write
    // above already moved those to the replacement vertex, and the redirect keeps a copy shared with earlier rows there too
    heldCollections.refresh(result);
    labelReplacements.redirect(result);
  }

  /**
   * Whether {@code item}, which follows {@code previous} in the clause, joins the simultaneous run of {@link #apply} that
   * writes {@code runVariable} instead of starting a new group: only property items on one variable form a run. An expression
   * target ({@code SET (CASE ... THEN n END).p = ...}) names no variable and joins the run it follows.
   */
  private static boolean continuesRun(final SetClause.SetItem previous, final SetClause.SetItem item, final String runVariable) {
    if (item.getType() != SetClause.SetType.PROPERTY || previous.getType() != SetClause.SetType.PROPERTY)
      return false;
    return item.getVariable() == null || runVariable == null || runVariable.equals(item.getVariable());
  }

  /**
   * Applies one group of items (see {@link #apply}): every right-hand side of the group is evaluated against the state the
   * earlier groups left, and only then are the writes of the group applied.
   */
  private void applyGroup(final List<SetClause.SetItem> items, final Result result, final Map<RID, MutableDocument> writtenDocs,
      final LabelReplacements labelReplacements) {
    // Phase 1: evaluate all right-hand-side expressions of the group against the graph state *before* the group runs.
    // A run of property items on one variable is a simultaneous assignment: every read must observe the value from before
    // the run, never a value written by an earlier item of the same run (issue #5190). E.g. "SET a.x = a.y, a.y = a.x" must
    // swap rather than copy.
    //
    // #5227: for a stand-alone SET the pre-group snapshot must be the LATEST COMMITTED state (what a locked read
    // would observe), NOT the possibly-stale record snapshot the MATCH loaded. reloadTarget() below reloads each
    // variable target to its current committed version before its right-hand side is evaluated, so a concurrent
    // transaction that committed between the MATCH read and this write is observed here instead of being silently
    // overwritten (a lost update on e.g. "SET a.c = a.c + 1"). The page pinned by the reload makes any commit that
    // lands AFTER this point fail the MVCC version check at commit, surfacing a retryable conflict the auto-retry
    // loop re-runs cleanly.
    final Object[] values = new Object[items.size()];
    final Object[] targets = new Object[items.size()];
    final String[] keys = new String[items.size()];
    final boolean[] keyIsNull = new boolean[items.size()];
    if (skipUnchangedPropertyWrites)
      alignAliasesOfTargets(items, result, writtenDocs);
    evaluateRightHandSides(items, result, writtenDocs, reloadLatestTarget, values, targets, keys, keyIsNull);

    // #8538: only values evaluated against the reloaded write targets are written, see reloadWrittenTargets(). Repeated
    // because a reload can change what another item writes (SET c.k = c.k + 1, d.n = d.n + c.k) or which record an
    // expression target names (SET (CASE WHEN c.k = 0 THEN c ELSE d END).n = ...). A round counts only when it reloads
    // a record no earlier round reloaded, so the loop settles; one that keeps finding new records is refused as a
    // retryable conflict rather than writing a value computed from a record it never reloaded. That cap is a safety
    // net no test reaches: a clause names finitely many records, and each can add at most one round.
    int rounds = 0;
    while (reloadWrittenTargets(items, result, writtenDocs, values, targets, keys, keyIsNull)) {
      if (++rounds > items.size() + MAX_EXTRA_RELOAD_ROUNDS)
        throw new ConcurrentModificationException("The SET clause did not settle on its write targets after " + rounds
            + " reloads. Please retry the operation");
      evaluateRightHandSides(items, result, writtenDocs, false, values, targets, keys, keyIsNull);
    }

    // A null written to a NOTNULL property is refused here, before any item of the group is written (issue #13227)
    refuseNullsOnNotNullProperties(items, result, writtenDocs, values, targets, keys, keyIsNull);

    // Phase 2: apply the writes using the pre-computed snapshot values. The records written are queued, not saved: apply()
    // saves each one once, after every group of the clause has been applied to it (issue #12824): saving it per item, or per
    // group (#13722), fired its BEFORE/AFTER UPDATE triggers more than once, on a half-applied record, while SQL UPDATE with
    // the same assignments saves it once
    for (int i = 0; i < items.size(); i++) {
      final SetClause.SetItem item = items.get(i);
      switch (item.getType()) {
      case PROPERTY:
        applyPropertySet(item, result, writtenDocs, labelReplacements, values[i], targets[i], keys[i], keyIsNull[i]);
        break;
      case REPLACE_MAP:
        applyReplaceMap(item, result, writtenDocs, asPropertyMap(values[i]));
        break;
      case MERGE_MAP:
        applyMergeMap(item, result, writtenDocs, asPropertyMap(values[i]));
        break;
      case LABELS:
        applyLabels(item, result, writtenDocs, labelReplacements, asLabelList(values[i]));
        break;
      }
    }
  }

  /**
   * Refuses the group when one of its items writes a null to a NOTNULL property of its target (issue #13227). openCypher
   * never stores a null, it removes the property ({@code SET n.p = null}, {@code SET n += {p: null}}) or leaves it out
   * ({@code SET n = {p: null}}), so the presence-based rule of the validator would never see the null that SQL refuses.
   * Asked between the two phases, so a refused group has written nothing. The properties {@code SET n = map} leaves out
   * are removals, not null writes, and stay accepted like {@code REMOVE n.p}.
   */
  private void refuseNullsOnNotNullProperties(final List<SetClause.SetItem> items, final Result result,
      final Map<RID, MutableDocument> writtenDocs, final Object[] values, final Object[] targets, final String[] keys,
      final boolean[] keyIsNull) {
    for (int i = 0; i < items.size(); i++) {
      final SetClause.SetItem item = items.get(i);
      switch (item.getType()) {
      case PROPERTY: {
        if (values[i] != null || keyIsNull[i])
          break;
        final Object target = item.getTargetExpression() != null ? targets[i] : resolveLatestDoc(item.getVariable(), result, writtenDocs);
        if (target instanceof Document doc)
          DocumentValidator.requireNullAllowed(doc.getType(), item.getKeyExpression() != null ? keys[i] : item.getProperty(), doc);
        break;
      }
      case REPLACE_MAP:
      case MERGE_MAP: {
        final Map<String, Object> map = asPropertyMap(values[i]);
        if (map == null || !map.containsValue(null))
          break;
        if (resolveLatestDoc(item.getVariable(), result, writtenDocs) instanceof Document doc)
          requireNullsAllowed(doc.getType(), map, doc);
        break;
      }
      default:
        break;
      }
    }
  }

  /** Refuses the null entries of a property map written to a record of {@code type} that are NOTNULL properties (#13227). */
  static void requireNullsAllowed(final DocumentType type, final Map<String, Object> map, final Document record) {
    for (final Map.Entry<String, Object> entry : map.entrySet())
      if (entry.getValue() == null)
        DocumentValidator.requireNullAllowed(type, entry.getKey(), record);
  }

  /**
   * Phase 1 of {@link #applyGroup}: evaluates every right-hand side (and every computed target and key) of the group against
   * the state before the group, into the given arrays.
   *
   * @param reload whether each variable target is first reloaded to its latest committed version (issue #5227)
   */
  private void evaluateRightHandSides(final List<SetClause.SetItem> items, final Result result,
      final Map<RID, MutableDocument> writtenDocs, final boolean reload, final Object[] values, final Object[] targets,
      final String[] keys, final boolean[] keyIsNull) {
    for (int i = 0; i < items.size(); i++) {
      final SetClause.SetItem item = items.get(i);
      switch (item.getType()) {
      case PROPERTY:
        // Resolve the latest doc first so self-referential reads across row fanout (e.g. via UNWIND) observe
        // prior-row writes, then snapshot target + key + value.
        if (reload)
          reloadTarget(item.getVariable(), result, writtenDocs);
        if (item.getTargetExpression() != null) {
          // WHICH record an expression target names is a read of the graph too, so it is answered from the state
          // before its group like every other read: "SET n.enabled = false, (CASE WHEN n.enabled THEN n END).flag = 1"
          // writes the flag, because the target joins the run of n and n.enabled was true when it began. Phase 2
          // re-resolves the captured record through labelReplacements, so a label write earlier in the clause still
          // moves the write with it.
          targets[i] = evaluator.evaluate(item.getTargetExpression(), result, context);
          // #5795: the CASE branch (or bracket-syntax base) can itself resolve to a variable that was deleted
          // earlier in the same query, e.g. SET (CASE WHEN true THEN t END).v = 99 after DELETE t. Unlike the
          // plain-variable branch, this path never goes through resolveLatestDoc(), so the check happens here.
          DeletedEntityMarker.checkNotDeleted(targets[i]);
          // #11693: only a node or a relationship holds properties. A map (or any other value) is refused here, before
          // any item of the group is written, instead of being skipped as if the write had happened.
          if (targets[i] != null && !(targets[i] instanceof Document))
            throw new TypeMismatchException("TypeError: Type mismatch: expected Node or Relationship but was "
                + CypherFunctionHelper.cypherTypeNameForError(targets[i]));
        }
        if (item.getKeyExpression() != null) {
          final Object keyValue = evaluator.evaluate(item.getKeyExpression(), result, context);
          // Assigned on every pass: a re-evaluation after a reload (#8538) can turn a null key into a real one
          keyIsNull[i] = keyValue == null;
          keys[i] = keyIsNull[i] ? null : propertyKey(keyValue);
        }
        // Coerce and validate HERE so an invalid value rejects the group before any of it has been written (the
        // earlier groups are undone by the rollback of the failed statement's transaction, see apply()).
        // The property name is the static one when the clause spells it (SET n.m2 = ...), the resolved key when it
        // computes it (SET n[$k] = ...); either way it is what a refusal has to be able to name (issue #7729).
        values[i] = coerceAndValidate(evaluator.evaluate(item.getValueExpression(), result, context),
            item.getProperty() != null ? item.getProperty() : keys[i], item.getValueExpression());
        break;
      case REPLACE_MAP:
      case MERGE_MAP:
        // A null target (an OPTIONAL MATCH that found nothing) writes nothing, and its right-hand side is not read: a null map
        // is refused only when there is a record to write it to, as in Neo4j (issue #13595)
        if (result.getProperty(item.getVariable()) == null) {
          values[i] = null;
          break;
        }
        if (reload)
          reloadTarget(item.getVariable(), result, writtenDocs);
        // Materialise the properties HERE, not at write time: an entity right-hand side evaluates to the live record,
        // and the copy is what the item read when it was evaluated, never what a later write makes of it
        // ("SET a += b, b.name = 'new'" copies b's old name, issue #12832). Resolving the shape now also means a
        // right-hand side that is neither an entity nor a map fails the group before any of it has been written.
        values[i] = toPropertyMap(evaluator.evaluate(item.getValueExpression(), result, context),
            item.getType() == SetClause.SetType.REPLACE_MAP ? "=" : "+=", item.getValueExpression());
        break;
      case LABELS:
        // A Cypher 25 dynamic label - SET n:$(expr) - is a read of the row, so it is answered from the state before
        // its group like every other right-hand side, and it is validated here so an unusable label is refused
        // before the label is written (issue #7059).
        values[i] = resolveLabels(item, result);
        break;
      }
    }
  }

  /**
   * #13228: refuses the clause when one of its plain variable targets (a property item with no target expression, a map
   * item, a label item) holds a value that is not a node or a relationship (a label item: not a node), see
   * {@link #requireGraphElement}. Called by {@link #apply} before the first group, so a refused clause writes nothing.
   */
  private static void requirePlainTargetsAreGraphElements(final List<SetClause.SetItem> items, final Result result) {
    for (int i = 0; i < items.size(); i++) {
      final SetClause.SetItem item = items.get(i);
      final String variable = item.getVariable();
      if (variable == null)
        continue;
      switch (item.getType()) {
      case PROPERTY:
        if (item.getTargetExpression() == null)
          requireGraphElement(result.getProperty(variable), false);
        break;
      case REPLACE_MAP:
      case MERGE_MAP:
        requireGraphElement(result.getProperty(variable), false);
        break;
      case LABELS:
        requireGraphElement(result.getProperty(variable), true);
        break;
      }
    }
  }

  /**
   * #13228: a SET or REMOVE whose target is a plain variable writes to a node or a relationship (a label, to a node). A map, a list,
   * a scalar or a path in that variable is refused with the type error Neo4j raises, before any item of its SET (or REMOVE) clause
   * is written, as {@code SET (expr).p} is since #11693, instead of being skipped as if the write had happened.
   * A null (an OPTIONAL MATCH that found nothing), a record that a DELETE of the statement replaced with its marker (refused
   * where it is read, #5795) and a result row are left to the write. A link - the record identity a LINK property, or a list of
   * them, holds ({@code WITH b.mentor AS m SET m.name = ...}) - is no node and no relationship either: it is refused as the same
   * link is as an expression target, instead of being skipped (issue #13595).
   *
   * @param label true for a label write, which only a node takes
   */
  static void requireGraphElement(final Object bound, final boolean label) {
    if (bound == null || bound instanceof Result || bound instanceof DeletedEntityMarker)
      return;
    // a record is a node or a relationship, and only a node takes a label
    if (bound instanceof Document && (!label || bound instanceof Vertex))
      return;
    throw new TypeMismatchException("TypeError: Type mismatch: expected " + (label ? "Node" : "Node or Relationship") + " but was "
        + CypherFunctionHelper.cypherTypeNameForError(bound));
  }

  /**
   * The property name a dynamic key of {@code SET n[key]} or {@code REMOVE n[key]} gives, which only a string can be: a number, a
   * boolean or a list used to name a property after its {@code toString()} (issue #14510). Neo4j refuses them with this type error.
   *
   * @param key the evaluated key, not null
   */
  static String propertyKey(final Object key) {
    if (key instanceof String name)
      return name;
    throw new TypeMismatchException("TypeError: Type mismatch: node or relationship property key must be given as String, but was "
        + CypherFunctionHelper.cypherTypeName(key));
  }

  /**
   * #8538: reloads, to its latest committed version, every target the clause is going to write that the first pass did
   * not reload already, which is what pins its page for the commit-time conflict check: every variable target of a
   * MERGE action, and every expression target of either kind of clause. Writing values evaluated against the record
   * the row carries would be a lost update, because {@code modify()} silently reloads a record whose page moved on, so
   * "ON MATCH SET c.n = c.n + 1" would overwrite a concurrent commit with a value computed from the older image while
   * the reload made that image look current to every commit-time check.
   * <p>
   * The caller evaluates every right-hand side again after a reload, and only the last result is written: the data is
   * always right, but a non-idempotent expression ({@code rand()}, a custom function with side effects) runs more than
   * once, and an expensive one (a pattern comprehension, a COLLECT subquery) costs more than once in a MERGE action
   * that writes. Every pass validates exactly like the first.
   * <p>
   * A target a MERGE action leaves untouched (an unchanged value, issue #4474) is not pinned, so a read-only match
   * stays conflict-free. That decision is taken on the record the row read: when a concurrent commit changed the
   * property to another value in between, the MERGE action keeps that value instead of writing its own, which a serial
   * execution after that commit would have done. This is the price of #4474 and deliberate, not a lost update: no
   * committed write disappears. The decision is taken on the values of the previous pass, so a reload can turn an item
   * judged a no-op into a write: the caller then calls this method again, which reloads that item's target too. A map
   * item always counts as a write, as it already did: {@link #applyMergeMap} and {@link #applyReplaceMap} always call
   * {@code modify()}. A label write is not a reload trigger here: its right-hand side never reads the record's
   * properties, and the rewrite reloads the vertex it copies itself ({@link LabelReplacements#replace}).
   *
   * @return whether any target was replaced in the row by its reloaded version, so the right-hand sides must be
   * evaluated again
   */
  private boolean reloadWrittenTargets(final List<SetClause.SetItem> items, final Result result,
      final Map<RID, MutableDocument> writtenDocs, final Object[] values, final Object[] targets, final String[] keys,
      final boolean[] keyIsNull) {
    boolean reloaded = false;
    for (int i = 0; i < items.size(); i++) {
      final SetClause.SetItem item = items.get(i);
      switch (item.getType()) {
      case PROPERTY: {
        if (keyIsNull[i])
          break;
        final String propertyName = item.getKeyExpression() != null ? keys[i] : item.getProperty();
        if (item.getTargetExpression() != null) {
          // An expression target (SET (CASE WHEN ... THEN n END).p = ...) names a record of the row that no variable
          // of the item names, so a stand-alone SET did not reload it either: both reload it here, in every alias. It is
          // reloaded even when the first pass judges the write a no-op: its record is only known once evaluated, too
          // late for alignAliasesOfTargets(), so the right-hand side may have read a different image of it through
          // another alias. applyPropertySet() still skips the write if the value turns out unchanged.
          if (targets[i] instanceof Document doc && reloadDocument(doc, result, null))
            reloaded = true;
        } else if (!reloadLatestTarget && item.getVariable() != null) {
          final Document doc = resolveLatestDoc(item.getVariable(), result, writtenDocs);
          if (doc != null && writesProperty(doc, propertyName, values[i]) && reloadTarget(item.getVariable(), result,
              writtenDocs))
            reloaded = true;
        }
        break;
      }
      case REPLACE_MAP:
      case MERGE_MAP:
        if (!reloadLatestTarget && values[i] != null && reloadTarget(item.getVariable(), result, writtenDocs))
          reloaded = true;
        break;
      default:
        break;
      }
    }
    return reloaded;
  }

  /**
   * Replaces {@code doc} with its mutable version, pinning its page and reloading it if the page moved on, in every
   * alias of the row that binds the record (a row can bind it twice: WITH c, c AS d), and in {@code variable} when the
   * record has no identity to match aliases by.
   *
   * @return whether the content the row held was not the one the write will be based on, so the right-hand sides
   * evaluated against it must be evaluated again. That is the case when {@code modify()} reloaded the record (it
   * replaces the record's buffer) or answered with the copy this transaction already modified, and only the first time
   * the clause reaches that record: an expression target such as {@code startNode(r)} loads a fresh copy at each
   * evaluation, and a copy of an already pinned page holds the latest committed content.
   */
  private boolean reloadDocument(final Document doc, final Result result, final String variable) {
    if (doc instanceof MutableDocument own) {
      // Nothing to reload, and the right-hand sides read this very copy: see requireOwnCopyStillSelected()
      requireOwnCopyStillSelected(own, result, selection, context);
      return false;
    }
    final RID rid = doc.getIdentity();
    // Every record a row binds is a BaseRecord; anything else has no image to compare, so it always re-evaluates
    final BaseRecord record = doc instanceof BaseRecord baseRecord ? baseRecord : null;
    final Binary readImage = record != null ? record.getBuffer() : null;
    final MutableDocument mutable = doc.modify();
    if (mutable == doc)
      return false;
    final boolean ownCopy = rid != null && context.getDatabase().getTransaction().getRecordFromCache(rid) == mutable;
    if (ownCopy && doc instanceof ImmutableDocument read)
      read.markCopyBuiltOnNewerRead(mutable);
    // #15831: asked before the mark is cleared. An earlier clause can have reloaded this very instance (the creation of a
    // relationship takes the node for update, and keeps no copy of it when a concurrent commit gave it an edge list), and then the
    // image it holds now is not the one the predicates were evaluated on: only the mark tells
    final boolean staleRead = mutable.isBasedOnStaleRead();
    // #8610: the values this clause writes are evaluated again against the reloaded content (below), never against the
    // read that went stale, so the write is not the stale read-modify-write the save refuses
    mutable.clearBasedOnStaleRead();
    final boolean contentHeld = readImage == null && !staleRead && rowHoldsContentOf(mutable, doc, result);
    if (rid != null)
      RowAliases.propagateUpdate(result, doc, mutable);
    if (variable != null)
      ((ResultInternal) result).setProperty(variable, mutable);

    // Coupled to how modify() hands a record over (ImmutableDocument.prepareForModify): a reload REPLACES the record's
    // buffer (BaseRecord.reload), so only a record whose buffer changed identity can have moved on since the read, and
    // then only if the bytes differ: a record found through an index carries no page version, so modify() reloads it
    // every time, and comparing the bytes is what keeps the uncontended write at a single evaluation. A lazily loaded
    // record had no buffer to compare, and the transaction's own modified copy, answered from its record cache, can
    // differ from the committed image the row read (an UNWIND fanning out onto a record already written re-evaluates
    // once per row for that reason). Any of the three asks for a new evaluation.
    final boolean contentChanged = ownCopy || staleRead || holdsOtherContent(doc, readImage);
    // A record with no identity has nothing to reload, so it never asks for another round: the loop would not settle
    if (!contentChanged || rid == null)
      return false;
    // #11818: the predicates that selected the record were decided on the content the row read. A concurrent commit that changed
    // what they read leaves a record the statement no longer selects: writing it would build on that commit, and two concurrent
    // "MATCH (r {k: $k}) WHERE r.claimed IS NULL SET r.claimed = $me" both claimed the record. The transaction's own copy is what
    // this transaction wrote, not a concurrent commit: the statement's own writes never unselect a row it already matched. Unless
    // it assigned no property yet and was built on a concurrent commit (#15831)
    if (!ownCopy && !contentHeld || staleRead && !mutable.arePropertiesAssigned())
      selection.requireStillSelected(rid, result, context);
    if (reloadedRids == null)
      reloadedRids = new HashSet<>();
    return reloadedRids.add(rid);
  }

  /**
   * Evaluates the predicates that selected the record again on {@code own}, the copy the transaction wrote, when it holds content
   * a concurrent commit changed since the transaction read the record and no property of the transaction (issue #15831). An earlier
   * clause took it for update to write its edge-list heads only - the first relationship of a node in a direction is created or the
   * head of its list moves - and evaluated no predicate: "MATCH (r) WHERE r.claimed IS NULL CREATE (r)-[:E]->(:H) SET r:Claimed"
   * then wrote a record it no longer selects. Once a property is assigned, the write that assigned it made this check, and what
   * the statement wrote itself never unselects a row it matched.
   * <p>
   * The stale-read mark stays on the copy: a value an earlier clause computed from the older read is still refused at save (#8610).
   */
  private static void requireOwnCopyStillSelected(final MutableDocument own, final Result row, final SelectionPredicates selection,
      final CommandContext context) {
    if (own.isBasedOnStaleRead() && !own.arePropertiesAssigned() && own.getIdentity() != null)
      selection.requireStillSelected(own.getIdentity(), row, context);
  }

  /**
   * Whether {@code doc}, which {@code modify()} was just called on, holds other content than {@code readImage}, the content the
   * row read: a lazily loaded record had none to compare, so it counts as changed. Shared with {@link RemoveStep} (issue #11818).
   */
  static boolean holdsOtherContent(final Document doc, final Binary readImage) {
    if (readImage == null)
      return true;
    final Binary current = doc instanceof BaseRecord record ? record.getBuffer() : null;
    return current != readImage && !sameContent(readImage, current);
  }

  /**
   * Whether the row holds, under another variable too, the content that {@code modify()} just loaded for {@code target}, a record
   * nothing had read yet, and built {@code mutable} on: every other copy of the record in the row is loaded and holds the same
   * content, and there is one at least. Nothing was committed since the row read the record then, so the predicates that selected
   * it are not evaluated again. They can fail on that content with no other transaction around: the rows of a
   * {@code CALL { } IN TRANSACTIONS} are re-read after the statement's own batches commit (issue #16084). A copy that is not
   * loaded, or holds other content, tells nothing, and leaves the check in place.
   */
  private static boolean rowHoldsContentOf(final MutableDocument mutable, final Document target, final Result row) {
    final RID rid = target.getIdentity();
    final Binary content = mutable.getBuffer();
    if (rid == null || content == null)
      return false;
    boolean held = false;
    for (final String name : row.getPropertyNames())
      if (row.getProperty(name) instanceof Document other && other != target && rid.equals(other.getIdentity())) {
        if (!(other instanceof ImmutableDocument copy) || copy.getBuffer() == null || !sameContent(content, copy.getBuffer()))
          return false;
        held = true;
      }
    return held;
  }

  /**
   * Takes {@code doc}, the write target a row binds, for update: {@code modify()} pins its page and reloads it when the page moved
   * on, and every alias of the row that binds the record follows the copy. When the reload brought content a concurrent commit
   * changed since the row read it (not what the transaction itself wrote), the predicates that selected the record are evaluated
   * again on it, and the write is refused as a retryable conflict when one no longer holds (issues #11818, #12593). Shared by the writes
   * that do not go through {@link #reloadDocument}: a REMOVE, and a label write of either clause.
   *
   * @return the copy to write, which the row binds now
   */
  static MutableDocument takeForUpdate(final Document doc, final Result row, final SelectionPredicates selection,
      final CommandContext context) {
    final Binary readImage = doc instanceof BaseRecord record ? record.getBuffer() : null;
    final MutableDocument mutable = doc.modify();
    if (mutable == doc) {
      requireOwnCopyStillSelected(mutable, row, selection, context);
      return mutable;
    }
    final boolean contentHeld = readImage == null && rowHoldsContentOf(mutable, doc, row);
    RowAliases.propagateUpdate(row, doc, mutable);
    final RID rid = doc.getIdentity();
    if (rid == null)
      return mutable;
    if (context.getDatabase().getTransaction().getRecordFromCache(rid) == mutable) {
      if (doc instanceof ImmutableDocument read)
        read.markCopyBuiltOnNewerRead(mutable);
      requireOwnCopyStillSelected(mutable, row, selection, context);
    } else if (mutable.isBasedOnStaleRead() || !contentHeld && holdsOtherContent(doc, readImage))
      selection.requireStillSelected(rid, row, context);
    return mutable;
  }

  /**
   * {@link #takeForUpdate} for the vertex a label write rewrites ({@link LabelReplacements#replace}), which reloads it itself when
   * no predicate selected it. A vertex a concurrent transaction deleted is left to the rewrite, which refuses it as a retryable
   * conflict.
   */
  static Vertex takeForLabelWrite(final Vertex vertex, final Result row, final SelectionPredicates selection,
      final CommandContext context) {
    if (selection == SelectionPredicates.NONE)
      return vertex;
    try {
      return (Vertex) takeForUpdate(vertex, row, selection, context);
    } catch (final RecordNotFoundException e) {
      return vertex;
    }
  }

  private static boolean sameContent(final Binary a, final Binary b) {
    return b != null && a.size() == b.size() && a.isSameRegionAs(0, b, 0, a.size());
  }

  /**
   * Points each node, relationship and path the row binds at the copy the statement wrote so far, so a right-hand side reads
   * that write (issue #14500). The step writes one row at a time, so what the transaction wrote is what the rows before this
   * one wrote: never a later row's write. The caller's map is asked first (a write of this clause not saved yet), then the
   * transaction, which also covers a MERGE action and a FOREACH body, whose map is new for each row, and the pattern of a
   * MERGE ({@link MergeStep}). One hash lookup per record, and nothing at all while neither has written anything. The records
   * in the row's lists and maps are the {@link HeldCollectionRefresher}'s.
   */
  static void alignAliasesWithWrittenDocs(final Result result, final Map<RID, MutableDocument> writtenDocs,
      final CommandContext context) {
    if (!(result instanceof ResultInternal row) || writtenDocs.isEmpty() && !WrittenCopy.resolves(context))
      return;
    // Built only for a row that binds a path: the commonest row binds nodes and relationships only, and pays no allocation
    UnaryOperator<Document> latest = null;
    for (final String name : result.getPropertyNames()) {
      final Object value = result.getProperty(name);
      final Object live;
      if (value instanceof Document doc)
        live = latestWritten(doc, writtenDocs);
      else if (value instanceof TraversalPath path) {
        if (latest == null)
          latest = doc -> latestWritten(doc, writtenDocs);
        live = path.withRecords(latest);
      } else
        continue;
      if (live != value) // NOPMD: both answer the value itself, by identity, when nothing in it was stale
        row.setProperty(name, live);
    }
  }

  /** The copy of {@code doc} this clause wrote and has not saved yet, else the one the transaction wrote, else {@code doc}. */
  private static Document latestWritten(final Document doc, final Map<RID, MutableDocument> writtenDocs) {
    final RID rid = doc.getIdentity();
    final MutableDocument written = rid != null && !writtenDocs.isEmpty() ? writtenDocs.get(rid) : null;
    return written != null ? written : WrittenCopy.of(doc);
  }

  /**
   * #8538: points every alias of the row that binds the record of a variable target at that target's own instance
   * (MATCH (d) MERGE (c) binds the same record twice, possibly read at different times). The no-op decision of a MERGE
   * action compares a value with the target, which is only sound when the right-hand side read the same image of the
   * record: "ON MATCH SET c.n = d.n + 1" with a stale d and a fresh c computes exactly the value c already holds, and
   * the skipped write would lose the increment.
   */
  private void alignAliasesOfTargets(final List<SetClause.SetItem> items, final Result result,
      final Map<RID, MutableDocument> writtenDocs) {
    for (final SetClause.SetItem item : items) {
      if (item.getVariable() == null || item.getType() == SetClause.SetType.LABELS)
        continue;
      final Document doc = resolveLatestDoc(item.getVariable(), result, writtenDocs);
      if (doc != null)
        RowAliases.propagateUpdate(result, doc, doc);
    }
  }

  /**
   * Whether setting {@code propertyName} to {@code value} changes {@code doc}: a MERGE action skips the write otherwise
   * (issue #4474).
   */
  private static boolean writesProperty(final Document doc, final String propertyName, final Object value) {
    if (value == null)
      return doc.has(propertyName);
    return !CypherValues.equalValues(doc.get(propertyName), CypherValues.asStored(doc, propertyName, value));
  }

  private void applyPropertySet(final SetClause.SetItem item, final Result result,
      final Map<RID, MutableDocument> writtenDocs, final LabelReplacements labelReplacements,
      final Object precomputedValue, final Object precomputedTarget, final String precomputedKey,
      final boolean keyIsNull) {
    final Object obj;
    final String variableToUpdate;

    if (item.getTargetExpression() != null) {
      // Expression target: SET (CASE WHEN ... THEN t END).prop = value, resolved in phase 1 against the state before
      // its group. A label write earlier in this clause replaced the record it named, so follow that move: the captured
      // vertex is the one the rewrite deleted.
      obj = precomputedTarget instanceof Vertex vertex ? labelReplacements.resolve(vertex) : precomputedTarget;
      if (obj == null)
        return; // CASE returned null, no-op (conditional SET pattern)
      variableToUpdate = null;
    } else {
      variableToUpdate = item.getVariable();
      obj = resolveLatestDoc(variableToUpdate, result, writtenDocs);
      if (obj == null)
        return;
    }

    if (!(obj instanceof Document target))
      return;
    // An expression target can name, through an instance of its own, a record an earlier item of this clause wrote and has
    // not saved yet: the write goes on that copy, or it would start from the record without that item and be saved over it
    final Document doc = pendingCopyOf(target);

    // Resolve the property name. For dynamic bracket syntax (SET n[keyExpr] = value) the name is computed at runtime
    // (snapshotted in phase 1); otherwise it is the static dot-syntax name.
    final String propertyName;
    if (item.getKeyExpression() != null) {
      if (keyIsNull)
        return; // null key is a no-op
      propertyName = precomputedKey;
    } else
      propertyName = item.getProperty();

    final Object value = precomputedValue;
    // Asked again here, on the record the write lands on: a label written earlier in the clause can have moved it to
    // another type than the one the check before the writes saw (issue #13227)
    if (value == null)
      DocumentValidator.requireNullAllowed(doc.getType(), propertyName, doc);

    // Issue #4474: a MERGE action never re-asserts a value the record already holds, because the write would bump
    // the MVCC version and invalidate the record for every concurrent reader that had matched it. The statistic is
    // still reported for an assignment, which is what Neo4j counts.
    if (skipUnchangedPropertyWrites && !writesProperty(doc, propertyName, value)) {
      // removing an absent property is no write and nothing to count; re-asserting a value still counts
      if (value != null)
        context.getStatistics().addPropertiesSet(1);
      return;
    }

    final MutableDocument mutableDoc = doc.modify();
    // When doc.modify() returns a fresher MutableDocument (e.g. from the tx cache in an outer transaction), update
    // the result row so that later reads see the latest state, not the original snapshot.
    if (mutableDoc != doc && variableToUpdate != null)
      ((ResultInternal) result).setProperty(variableToUpdate, mutableDoc);

    final boolean propertyExisted;
    if (value == null) {
      // Removing an absent property is a no-op for Neo4j-compatible statistics: only count it when the property
      // actually existed before the removal.
      propertyExisted = mutableDoc.has(propertyName);
      mutableDoc.remove(propertyName);
    } else {
      mutableDoc.set(propertyName, value);
      propertyExisted = true;
    }
    markWritten(mutableDoc);

    // Neo4j counts both a property assignment and a genuine (existing-property) null-valued removal under
    // "properties set".
    final QueryStatistics stats = context.getStatistics();
    if (propertyExisted)
      stats.addPropertiesSet(1);

    // Record the latest written state so subsequent rows can read through it.
    final RID savedRid = mutableDoc.getIdentity();
    if (savedRid != null)
      writtenDocs.put(savedRid, mutableDoc);
    heldCollections.written(mutableDoc);

    RowAliases.propagateUpdate(result, doc, mutableDoc);
    // Fallback: ensure the named variable is updated even when doc has no identity yet
    if (variableToUpdate != null && doc.getIdentity() == null)
      ((ResultInternal) result).setProperty(variableToUpdate, mutableDoc);
  }

  private void applyReplaceMap(final SetClause.SetItem item, final Result result,
      final Map<RID, MutableDocument> writtenDocs, final Map<String, Object> map) {
    // a null target, the only one left without a map (see evaluateRightHandSides), writes nothing
    final Document doc = resolveLatestDoc(item.getVariable(), result, writtenDocs);
    if (doc == null)
      return;
    // issue #13227, asked again on the record the write lands on, see applyPropertySet()
    requireNullsAllowed(doc.getType(), map, doc);

    final MutableDocument mutableDoc = doc.modify();
    if (mutableDoc != doc)
      ((ResultInternal) result).setProperty(item.getVariable(), mutableDoc);

    // Remove all existing properties. Only a reserved metadata name (@rid, @type, ...) is not one: any other @-prefixed name is an
    // ordinary property, written and read back like the rest (MutableDocument.isReservedName), so it goes with the others
    final Set<String> existingProps = new HashSet<>(mutableDoc.getPropertyNames());
    for (final String prop : existingProps) {
      if (!MutableDocument.isReservedName(prop))
        mutableDoc.remove(prop);
    }

    // Set new properties from map (skip null values - they mean "remove")
    int propertiesSet = 0;
    for (final Map.Entry<String, Object> entry : map.entrySet()) {
      if (entry.getValue() != null) {
        mutableDoc.set(entry.getKey(), entry.getValue());
        propertiesSet++;
      }
    }

    // Neo4j counts both the properties written and the pre-existing properties removed by the replace (i.e. not
    // re-set with a non-null value), matching applyPropertySet/applyMergeMap.
    propertiesSet += CypherStatisticsHelper.countRemovedProperties(existingProps, map);

    markWritten(mutableDoc);
    context.getStatistics().addPropertiesSet(propertiesSet);
    final RID savedRid = mutableDoc.getIdentity();
    if (savedRid != null)
      writtenDocs.put(savedRid, mutableDoc);
    heldCollections.written(mutableDoc);
    RowAliases.propagateUpdate(result, doc, mutableDoc);
    if (doc.getIdentity() == null)
      ((ResultInternal) result).setProperty(item.getVariable(), mutableDoc);
  }

  private void applyMergeMap(final SetClause.SetItem item, final Result result,
      final Map<RID, MutableDocument> writtenDocs, final Map<String, Object> map) {
    // a null target, the only one left without a map (see evaluateRightHandSides), writes nothing
    final Document doc = resolveLatestDoc(item.getVariable(), result, writtenDocs);
    if (doc == null)
      return;
    // issue #13227, asked again on the record the write lands on, see applyPropertySet()
    requireNullsAllowed(doc.getType(), map, doc);

    final MutableDocument mutableDoc = doc.modify();
    if (mutableDoc != doc)
      ((ResultInternal) result).setProperty(item.getVariable(), mutableDoc);

    // Merge: non-null values set the property, a null value removes it. Removing a property that does not exist is a
    // no-op and is not counted (Neo4j reports properties-set only for changes).
    int propertiesSet = 0;
    for (final Map.Entry<String, Object> entry : map.entrySet()) {
      if (entry.getValue() == null) {
        if (mutableDoc.has(entry.getKey())) {
          mutableDoc.remove(entry.getKey());
          propertiesSet++;
        }
      } else {
        mutableDoc.set(entry.getKey(), entry.getValue());
        propertiesSet++;
      }
    }

    markWritten(mutableDoc);
    context.getStatistics().addPropertiesSet(propertiesSet);
    final RID savedRid = mutableDoc.getIdentity();
    if (savedRid != null)
      writtenDocs.put(savedRid, mutableDoc);
    heldCollections.written(mutableDoc);
    RowAliases.propagateUpdate(result, doc, mutableDoc);
    if (doc.getIdentity() == null)
      ((ResultInternal) result).setProperty(item.getVariable(), mutableDoc);
  }

  /**
   * Queues {@code doc}, which an item of the clause has just written, for the save {@link #apply} performs once every item has
   * been applied (issue #12824). A record with no identity yet is saved now, as before: its save creates it, which is no
   * update, and gives it the identity later items and rows find it by.
   */
  private void markWritten(final MutableDocument doc) {
    if (doc.getIdentity() == null) {
      doc.save();
      return;
    }
    for (int i = 0; i < pendingSaves.size(); i++)
      if (pendingSaves.get(i) == doc)
        return;
    pendingSaves.add(doc);
  }

  /** The unsaved copy an earlier item of the clause wrote of the record {@code doc} names, or {@code doc} itself. */
  private Document pendingCopyOf(final Document doc) {
    final RID rid = doc.getIdentity();
    if (rid != null)
      for (int i = 0; i < pendingSaves.size(); i++) {
        final MutableDocument pending = pendingSaves.get(i);
        if (pending != doc && rid.equals(pending.getIdentity()))
          return pending;
      }
    return doc;
  }

  /**
   * Readies the records the clause has written and not saved yet for the label write that moves {@code vertex} to another type
   * (issue #12824), and answers the instance the move has to copy.
   * <ul>
   *   <li>the vertex's own unsaved copy is what the move copies, and it is dropped from the queue unsaved: the move deletes the
   *       record, so saving it first only fired its UPDATE triggers on a half-applied record about to disappear;</li>
   *   <li>a record the move rewrites is saved first: an edge of the vertex (re-created from what the transaction holds, which is
   *       only what was saved) and a vertex at the other end of one (whose edge list the move rewrites on the saved copy, so
   *       its own unsaved copy, saved later, would overwrite the re-attached edges);</li>
   *   <li>every other record stays queued and is saved once at the end of the clause.</li>
   * </ul>
   */
  private Vertex prepareForLabelMove(final Vertex vertex) {
    if (pendingSaves.isEmpty())
      return vertex;
    final RID rid = vertex.getIdentity();
    Vertex toMove = vertex;
    int kept = 0;
    for (int i = 0; i < pendingSaves.size(); i++) {
      final MutableDocument pending = pendingSaves.get(i);
      if (pending instanceof Vertex pendingVertex && rid.equals(pending.getIdentity()))
        toMove = pendingVertex;
      else if (isRewrittenByLabelMove(pending, vertex, rid))
        save(pending);
      else
        pendingSaves.set(kept++, pending);
    }
    for (int i = pendingSaves.size() - 1; i >= kept; i--)
      pendingSaves.remove(i);
    return toMove;
  }

  /** Whether moving {@code vertex} (whose RID is {@code rid}) to another type rewrites {@code pending}. */
  private static boolean isRewrittenByLabelMove(final MutableDocument pending, final Vertex vertex, final RID rid) {
    if (pending instanceof Edge edge)
      return rid.equals(edge.getOut()) || rid.equals(edge.getIn());
    if (pending instanceof Vertex other)
      // An edge of a unidirectional type that ends in the vertex is stored on its source only
      return vertex.isConnectedTo(other) || other.isConnectedTo(vertex, Vertex.DIRECTION.OUT);
    // A document is no part of the graph the move rewrites
    return false;
  }

  /**
   * Refuses the clause when a vertex it moved to the type of a new label still does not satisfy that type's existence constraints
   * (issue #14509). The move writes the vertex before the items that follow the label item are applied, so the constraints are asked
   * of it here, on the record the clause leaves: the saves of {@link #savePending} already validate every record an item wrote, and
   * a vertex that no item wrote after its move is asked here only. A vertex a later label item of the clause moved again is the
   * replacement's business.
   */
  private void requireExistenceOfMovedVertices(final LabelReplacements labelReplacements) {
    for (int i = 0; i < movedVertices.size(); i++) {
      final MutableVertex moved = movedVertices.get(i);
      if (labelReplacements.resolve(moved) == moved)
        DocumentValidator.requireExistenceConstraints(moved);
    }
  }

  /** Saves every record the clause has written since the last call, once each, in the order the clause first wrote them. */
  private void savePending() {
    for (int i = 0; i < pendingSaves.size(); i++)
      save(pendingSaves.get(i));
    pendingSaves.clear();
  }

  /**
   * Saves a record the clause wrote. A node or relationship the statement created is still being created by it, so a READONLY
   * property it is given a value for here is part of the creation, as it is when the SET is written with the record (issue #14551);
   * any other record is an alteration of what is stored and is refused as it always was.
   */
  private void save(final MutableDocument doc) {
    try (final DocumentValidator.ReadonlyDeferral ignored = createdRecords != null ? createdRecords.completing(doc) : null) {
      doc.save();
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> asPropertyMap(final Object phase1Value) {
    return (Map<String, Object>) phase1Value;
  }

  /**
   * Resolves the right-hand side of {@code SET x = y} / {@code SET x += y} to the properties it contributes.
   * <p>
   * Cypher accepts a map literal, a node or a relationship there - copying every property off another entity is the
   * documented way to clone one - so anything else is a type error rather than a discarded write (issue #6832). A
   * null right-hand side is one of them: it used to be a silent no-op, which Neo4j refuses as it refuses any value that is
   * not a map (issue #13595). {@link NewNodeSetFolding} resolves a folded map item through here too, so a folded and an
   * applied write accept and refuse the same values.
   *
   * @return the properties, never null
   */
  @SuppressWarnings("unchecked")
  static Map<String, Object> toPropertyMap(final Object value, final String operator,
      final Expression valueExpression) {
    final Map<String, Object> source;
    if (value instanceof Map)
      source = (Map<String, Object>) value;
    else if (value instanceof Document sourceDoc)
      source = sourceDoc.propertiesAsMap();
    else
      throw new IllegalArgumentException("TypeError: InvalidArgumentType - the right-hand side of '" + operator
          + "' must be a map, a node or a relationship, but was " + (value == null ? "NULL" : value.getClass().getSimpleName()));

    // Always a copy, never the map itself. A MutableDocument hands out a live view of its own properties, and the
    // replace form clears the target before reading this map, so "SET a = a" would otherwise read a map it has just
    // emptied. Coercing and validating the entries here rather than at write time is what lets an invalid one reject
    // the clause before any earlier item has been written.
    // The origin is the record itself when the right-hand side was an entity: "SET t = n" names no property and no
    // value, so without it a refusal can only say that something, somewhere, was a map. Otherwise it is the
    // right-hand side as written, which is what names the parameter in "SET t += $p" (issue #7729).
    final Object origin = value instanceof Document sourceRecord ? sourceRecord : valueExpression;
    final Map<String, Object> materialised = new LinkedHashMap<>(source.size());
    for (final Map.Entry<String, Object> entry : source.entrySet())
      materialised.put(entry.getKey(), coerceAndValidate(entry.getValue(), entry.getKey(), origin));
    return materialised;
  }

  private Document resolveLatestDoc(final String variable, final Result result,
      final Map<RID, MutableDocument> writtenDocs) {
    final Object raw = result.getProperty(variable);
    // #5795: a node deleted earlier in the same query is replaced in the result row with a DeletedEntityMarker (see
    // DeleteStep). Using it as a SET write target must fail the same way reading a property from it already does,
    // instead of silently no-op'ing (which let the preceding DELETE commit while the SET vanished).
    DeletedEntityMarker.checkNotDeleted(raw);
    if (!(raw instanceof Document rawDoc))
      return null;
    final RID rid = rawDoc.getIdentity();
    if (rid != null) {
      final MutableDocument latest = writtenDocs.get(rid);
      if (latest != null && latest != raw) {
        ((ResultInternal) result).setProperty(variable, latest);
        return latest;
      }
    }
    return rawDoc;
  }

  /**
   * #5227: resolves the target variable and replaces it in the result row with its mutable, latest-committed
   * version so a SET right-hand side is evaluated against the current state of the record, not the snapshot the
   * MATCH loaded. {@link com.arcadedb.database.ImmutableDocument#modify()} force-reloads a record that was read
   * outside the write path to its latest committed version and pins its page in the transaction; evaluating the
   * right-hand side against that (instead of a stale MATCH buffer) prevents concurrent read-modify-write updates
   * from being silently lost, while the pinned page makes any later concurrent commit fail the commit-time MVCC
   * version check as a retryable conflict. A record already written earlier in this transaction (in
   * {@code writtenDocs}) is a {@link MutableDocument} whose {@code modify()} returns itself, so cross-row
   * read-your-writes semantics are preserved.
   * <p>
   * A MERGE action does this only for a target it writes: see {@link #reloadWrittenTargets}.
   *
   * @return whether the row now holds a different record than before
   */
  private boolean reloadTarget(final String variable, final Result result, final Map<RID, MutableDocument> writtenDocs) {
    if (variable == null)
      return false;
    final Document doc = resolveLatestDoc(variable, result, writtenDocs);
    return doc != null && reloadDocument(doc, result, variable);
  }

  /**
   * Resolves the labels this item writes: the statically written ones, plus whatever each Cypher 25
   * {@code $(expression)} label evaluates to against the current row. A dynamic expression may yield a single label
   * or a list of them, and a value that is not usable as a type name is refused rather than {@code toString()}-ed
   * into one - see {@link Labels#appendDynamicLabels}.
   */
  private List<String> resolveLabels(final SetClause.SetItem item, final Result result) {
    if (!item.hasLabelExpressions())
      return item.getLabels();

    final List<String> resolved = new ArrayList<>(item.getLabels().size() + item.getLabelExpressions().size());
    resolved.addAll(item.getLabels());
    for (final Expression labelExpression : item.getLabelExpressions())
      Labels.appendDynamicLabels(resolved, evaluator.evaluate(labelExpression, result, context), "SET");
    return resolved;
  }

  @SuppressWarnings("unchecked")
  private static List<String> asLabelList(final Object value) {
    return (List<String>) value;
  }

  private void applyLabels(final SetClause.SetItem item, final Result result,
      final Map<RID, MutableDocument> writtenDocs, final LabelReplacements labelReplacements,
      final List<String> labelsToAdd) {
    final Object obj = result.getProperty(item.getVariable());
    // #5795: reject a label write targeting a node deleted earlier in the same query instead of silently no-op'ing.
    DeletedEntityMarker.checkNotDeleted(obj);
    if (!(obj instanceof Vertex vertex))
      return;
    // A virtual node (create.vNode) has no stored type to rewrite under a composite one (issue #12109)
    if (vertex instanceof VirtualVertex virtual)
      throw virtual.unsupported("relabelled");

    // If this vertex was already replaced on a prior row (row fanout hitting the same node), redirect to the
    // replacement so the idempotency check below reads the current type. The per-row redirect() at the top of
    // apply() reaches this alias too, so today this only re-confirms it; it stays because it makes the method
    // correct on its own terms - the write target is resolved here, not assumed to have been resolved by the
    // caller - and it costs one map lookup that is skipped entirely until a label write actually happens.
    final Vertex prior = labelReplacements.resolve(vertex);
    if (prior != vertex) {
      RowAliases.propagateUpdate(result, vertex, prior);
      vertex = prior;
    }
    // The RID the write is about to displace: the live one, not the one the row happened to carry.
    final RID originalRid = vertex.getIdentity();

    // The labels the new type has to be built from are the vertex's OWN labels, not every label it answers to: an
    // inherited one comes back through the hierarchy, and naming it in the composite instead of the subtype that
    // carries it would move the vertex out of that subtype (issue #6363). A label the vertex already answers to -
    // its own, or one it inherits - is already present and adds nothing.
    final DocumentType currentType = vertex.getType();
    final List<String> allLabels = new ArrayList<>(Labels.getOwnLabels(vertex));
    int newLabelsCount = 0;
    for (final String label : labelsToAdd)
      if (!currentType.instanceOf(label) && !allLabels.contains(label)) {
        // Validated only once the label is known to be genuinely new to this vertex. A label it already answers
        // to is filtered out above and must stay a no-op rather than an error - SET n:`~NO_LABEL~` on an
        // already-unlabelled vertex is exactly that case (issue #6395) - and a separator-carrying label it
        // already carries is legitimate, so only what SET adds is refused (issue #8100).
        allLabels.add(Labels.requireUsableLabelName(label, "a label in SET"));
        newLabelsCount++;
      }

    // Create the composite type for the combined labels
    final String newTypeName = Labels.ensureCompositeType(context.getDatabase().getSchema(), allLabels);

    // If the type hasn't changed, nothing to do (all labels already present)
    if (vertex.getTypeName().equals(newTypeName))
      return;

    // The rewrite copies the latest committed content (#8538): what the predicates that selected the vertex read is checked on it
    // first, as a property write checks it (issue #12593)
    vertex = takeForLabelWrite(vertex, result, selection, context);

    // Rewrite the vertex under the composite type: the record moves, and the replacement is recorded so this row and
    // every later one follow it. The move copies what the clause wrote to the vertex so far (issue #12824).
    // The new type may require a property that an item after this one supplies: asked once the clause has applied every item (#14509).
    // A node or relationship the statement created keeps being one it is still creating when the move gives it a new record (#14551)
    movedVertices.add(labelReplacements.replace(prepareForLabelMove(vertex), newTypeName, true));
    if (newLabelsCount > 0)
      context.getStatistics().addLabelsAdded(newLabelsCount);

    labelReplacements.redirect(result);
    // Invalidate any property-SET state for the old RID so subsequent rows don't read stale MutableDocument entries.
    // Combined SET n.prop+n:Label across fanout still has ordering-dependent behaviour, but this prevents outright
    // stale reads.
    writtenDocs.remove(originalRid);
  }

  /**
   * Coerces a right-hand-side value to its stored Java type and rejects the ones a property cannot hold. Every write
   * goes through here, so {@code SET n = {x: {y: 1}}} is refused exactly like the {@code SET n.x = {y: 1}} that Neo4j
   * refuses with "Property values can only be of primitive types or arrays thereof" - the map forms used to be the
   * way around the check. Every call is made in phase 1, so the clause is refused as a whole rather than halfway
   * through. {@link CreateStep} and {@link MergeStep}'s creation branch apply the same check through
   * {@link CypherValues#coerceAndValidatePropertyValue} (issue #7629), so a map property value is refused the same
   * way whichever clause writes it.
   */
  private static Object coerceAndValidate(final Object value, final String propertyName, final Object valueOrigin) {
    return CypherValues.coerceAndValidatePropertyValue(value, propertyName, valueOrigin);
  }
}
