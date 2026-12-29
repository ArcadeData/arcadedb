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

import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CreateClause;
import com.arcadedb.query.opencypher.ast.DeleteClause;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.ForeachClause;
import com.arcadedb.query.opencypher.ast.MergeClause;
import com.arcadedb.query.opencypher.ast.RemoveClause;
import com.arcadedb.query.opencypher.ast.SetClause;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.DeletedReferences;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.executor.LabelReplacements;
import com.arcadedb.query.opencypher.executor.MatchedContent;
import com.arcadedb.query.opencypher.executor.RowAliases;
import com.arcadedb.query.opencypher.executor.SelectionPredicates;
import com.arcadedb.query.opencypher.executor.WrittenCopy;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.IteratorResultSet;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * Execution step for FOREACH clause.
 * FOREACH iterates over a list and executes write clauses (CREATE, SET, DELETE, MERGE)
 * for each element, then passes through the original input rows unchanged.
 * <p>
 * Example: FOREACH (i IN [1, 2, 3] | CREATE (:Node {id: i}))
 */
public class ForeachStep extends AbstractExecutionStep {
  /**
   * CommandContext variable holding the active {@link DeleteStep.DeletedSoFar} instance for the current FOREACH
   * hierarchy. A FOREACH nested in the body of another runs on a plan of its own per iteration, so without this it would keep
   * its own record of what it deleted: the outer loop would serve its rows without knowing the inner one removed a node they
   * hold. Nested FOREACH loops share the outermost one's DeletedSoFar instead (issue #12548).
   */
  public static final String FOREACH_DELETED_SO_FAR_VAR = "__cypherForeachDeletedSoFar__";
  private static final String HIDDEN_OUTER_PREFIX = "\0";
  private final ForeachClause foreachClause;
  // WHAT THE DELETES OF EVERY ITERATION HAVE DELETED SO FAR: AN ELEMENT A LATER ITERATION BINDS AGAIN, OR A RELATIONSHIP
  // AN EARLIER ONE'S DETACH TOOK AWAY, IS NOT DELETED AND COUNTED AGAIN (#10008)
  private final DeleteStep.DeletedSoFar deletedSoFar = new DeleteStep.DeletedSoFar();
  // THE ROWS SERVED READ WHAT THE DELETES ABOVE DELETED THROUGH THEIR ALIASES, LISTS, MAPS AND PATHS (#12548)
  private final DeletedReferences deletedReferences = new DeletedReferences(deletedSoFar);
  private final ExpressionEvaluator evaluator;
  private final CypherFunctionFactory functionFactory;

  /**
   * When true, the whole upstream row set is read to completion before the first FOREACH iteration
   * runs. Needed only when this FOREACH's body contains a DELETE ({@link ForeachClause#containsDelete()})
   * AND the MATCH feeding this FOREACH can let a later row observe what an earlier row's DELETE already
   * removed - either because it has disconnected path patterns (see
   * {@link com.arcadedb.query.opencypher.ast.MatchClause#hasDisconnectedPathPatterns(java.util.List)}),
   * which can bind the same underlying vertex/edge across more than one output row (issue #6491), or
   * because it has a variable-length/quantified relationship (see
   * {@link com.arcadedb.query.opencypher.ast.MatchClause#hasVariableLengthRelationships(java.util.List)}),
   * whose traverser keeps edge-segment cursors open across the rows it is still producing (issue #7023), or
   * because a relationship pattern before it is still being walked and the body holds a DETACH DELETE
   * ({@link ForeachClause#containsDetachDelete()}), which cuts the edge lists of that walk (issue #12254).
   * Either way, a DELETE inside one iteration's body removing an entity while a later row is still being
   * produced makes that row dereference an already-removed record - the identical hazard
   * {@code DeleteStep} guards against, just reached through FOREACH's own row-by-row loop instead.
   */
  private final boolean eagerMaterialize;

  /**
   * When true, the FOREACH body is executed for every upstream row before the first output row is
   * emitted, instead of one {@code nRecords}-sized batch at a time.
   * <p>
   * The pull model hands {@code nRecords} (100, see {@code CypherExecutionPlan}) down the pipeline,
   * so without this flag a FOREACH followed by a clause that reads the graph applies the writes of a
   * whole batch of rows and only then lets the reader see the first of them. The reader therefore
   * observes neither the pre-FOREACH state nor the post-FOREACH state but a snapshot taken at an
   * arbitrary batch boundary: {@code UNWIND range(0, 100) AS i FOREACH (j IN range(0, 9) | CREATE
   * (:L1)) CALL meta.stats() YIELD value AS stats RETURN stats.nodeCount} reported 1000 for the
   * first 100 rows and 1010 for the 101st, purely because 100 is the batch size (issue #6922).
   * <p>
   * openCypher makes an updating clause eager with respect to a following read for exactly this
   * reason, so the fix is to finish all the writes first: every downstream row then sees the same,
   * complete post-FOREACH graph.
   * <p>
   * A later projection is such a reader too: when several rows bind the same node and the body writes
   * it for only some of them, the rows hold their own copy of the record, and a {@code RETURN n.x} of a
   * row whose iteration did not write read the value from before the statement (issue #13141). The
   * rows are therefore held, and lined up with the copies the transaction wrote, whenever a clause
   * follows the FOREACH, as SET, REMOVE and MERGE do since #12656. A FOREACH that ends the statement has
   * no reader after it and keeps streaming ({@link #streamRows()}).
   * <p>
   * What eagerness costs is memory: the input rows are held until the last write is applied. A bulk
   * query whose input does not fit in memory can trade the guarantee back for streaming by setting
   * {@code arcadedb.opencypher.foreachEagerRead} to false. Chunking instead of streaming would not
   * be a fix - a smaller chunk only moves the boundary the reader sees the writes at.
   */
  private final boolean eagerExecution;
  // The predicates in force where the body starts (issue #12593)
  private final SelectionPredicates bodySelection;
  // SET WHEN THIS STEP ENDS THE STATEMENT: NOTHING READS ITS ROWS, SO IT DOES NOT HOLD THEM UNTIL EVERY ROW HAS WRITTEN
  private boolean streamsRows = false;
  // SET WHEN NO CLAUSE AFTER THIS ONE READS WHAT IT WRITES BUT ONE OF THEM WRITES TOO: A ROW IS WRITTEN WHEN IT IS TAKEN
  private boolean oneRowAtATime = false;

  // THE ROWS MATERIALIZED, UNDER THE PER-OPERATION CAP AND THE HEAP BUDGET OF ALL THE QUERIES (ISSUES #8585, #8591). ON
  // THE STEP: THE CLOSE() OF A QUERY REACHES THE STEPS, NOT THEIR RESULT SETS
  private OperationHeapLimit heapLimit;
  // THE INPUT ROWS AN EAGER EXECUTION HOLDS UNTIL THE LAST WRITE IS APPLIED (see eagerExecution), UNDER THE SAME LIMITS
  private OperationHeapLimit eagerHeapLimit;

  public ForeachStep(final ForeachClause foreachClause, final CommandContext context,
                     final CypherFunctionFactory functionFactory) {
    this(foreachClause, context, functionFactory, false, false, SelectionPredicates.NONE);
  }

  /**
   * @param enclosing the predicates in force at the FOREACH, which selected the records its body writes: the body's SET, REMOVE
   *                  and MERGE evaluate them again on a target reloaded with changed content, as the same write outside a FOREACH
   *                  does (issue #12593)
   */
  public ForeachStep(final ForeachClause foreachClause, final CommandContext context,
                     final CypherFunctionFactory functionFactory, final boolean eagerMaterialize,
                     final boolean eagerExecution, final SelectionPredicates enclosing) {
    super(context);
    this.foreachClause = foreachClause;
    this.functionFactory = functionFactory;
    this.evaluator = new ExpressionEvaluator(functionFactory);
    this.eagerMaterialize = eagerMaterialize;
    this.eagerExecution = eagerExecution;
    // The body binds the loop variable over any outer variable of that name, so a predicate reading the outer one is out of scope
    this.bodySelection = enclosing.inBody(null, foreachClause.getVariable());
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    final boolean hasPrevious = prev != null;

    return new ResultSet() {
      private ResultSet prevResults = null;
      private List<Result> materializedInput = null;
      private int materializedIndex = 0;
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex = 0;
      private boolean finished = false;
      private final LabelReplacements labelReplacements = LabelReplacements.of(context);

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size())
          return true;
        if (finished)
          return false;
        if (oneRowAtATime)
          return inputHasNext();
        fetchMore(nRecords);
        return bufferIndex < buffer.size();
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        if (bufferIndex >= buffer.size())
          // one row at a time: the body runs when the row is taken, not when the step after asks whether there is one
          fetchMore(nRecords);
        final Result result = buffer.get(bufferIndex++);
        // A record this row holds may have been replaced after it was buffered: by a later row of the same batch, or by a
        // label write of a step downstream that consumed the rows served before it (a CALL body). Served with the live
        // records, not the deleted ones (issue #11764). Free while the statement replaced nothing: redirect() returns at
        // once, and otherwise it is one walk per row served
        labelReplacements.redirect(result);
        // A node an iteration of any row deleted is read as deleted through the aliases, lists, maps and paths this row holds
        // (issue #12548). Free while the statement deleted nothing
        final DeleteStep.DeletedSoFar active = activeDeletedSoFar(context);
        if (!active.isEmpty())
          (active == deletedSoFar ? deletedReferences : new DeletedReferences(active)).mark(result); // NOPMD: by identity
        if (finished && eagerHeapLimit != null && bufferIndex == buffer.size()) {
          // EVERY ROW OF THE EAGER EXECUTION WAS SERVED: IT IS NOT NEEDED ANYMORE, EVEN IF THE CONSUMER KEEPS THE RESULT
          // SET OPEN
          buffer.clear();
          bufferIndex = 0;
          eagerHeapLimit.release();
        }
        return result;
      }

      private boolean hasMoreInput() {
        return materializedInput != null ? materializedIndex < materializedInput.size() : prevResults.hasNext();
      }

      private Result nextInput() {
        return materializedInput != null ? materializedInput.get(materializedIndex++) : prevResults.next();
      }

      private boolean inputHasNext() {
        openInput();
        if (hasMoreInput())
          return true;
        finished = true;
        return false;
      }

      private void openInput() {
        if (prevResults == null) {
          if (hasPrevious)
            prevResults = prev.syncPull(context, nRecords);
          else {
            // Standalone FOREACH - create single empty input row
            prevResults = new IteratorResultSet(List.of((ResultInternal) new ResultInternal()).iterator());
          }
          if (eagerMaterialize) {
            // Read the whole upstream MATCH before the first FOREACH-body DELETE runs: see the
            // eagerMaterialize field doc and DeleteStep's identical mechanism for issue #6491.
            final long eagerBegin = context.isProfiling() ? System.nanoTime() : 0;
            materializedInput = new ArrayList<>();
            heapLimit = OperationHeapLimit.of(context, "FOREACH of the matched rows");
            try {
              while (prevResults.hasNext()) {
                final Result row = prevResults.next();
                materializedInput.add(row);
                heapLimit.add(materializedInput.size(), row);
              }
            } catch (final RuntimeException e) {
              materializedInput = null;
              releaseHeap();
              throw e;
            }
            if (context.isProfiling())
              cost += System.nanoTime() - eagerBegin;
          }
        }
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;
        openInput();

        // The body runs for every row before the first one is handed out (see eagerExecution). The drain is one region the
        // statement-level deadline check cannot reach, and a row whose list is empty never reaches the per-element check
        final boolean drains = eagerExecution && !streamsRows;
        final WorkGuard guard = drains ? WorkGuard.forCommandDeadline(context) : null;
        try {
          while ((drains || buffer.size() < (oneRowAtATime ? 1 : n)) && hasMoreInput()) {
            if (guard != null)
              guard.check();
            final Result inputRow = nextInput();
            final long begin = context.isProfiling() ? System.nanoTime() : 0;
            try {
              if (context.isProfiling())
                rowCount++;

              executeForeach(inputRow, context);
              // Pass through the input row unchanged
              buffer.add(inputRow);
              if (drains) {
                // HELD UNTIL THE LAST WRITE IS APPLIED, NOT JUST FOR A BATCH (a materialized input shares the rows, so they
                // are counted twice while both hold them: conservatively)
                if (eagerHeapLimit == null)
                  eagerHeapLimit = OperationHeapLimit.of(context, "FOREACH eager execution");
                eagerHeapLimit.add(buffer.size(), inputRow);
              }
            } finally {
              if (context.isProfiling())
                cost += System.nanoTime() - begin;
            }
          }
        } catch (final RuntimeException | Error e) {
          // A FAILED DRAIN HANDS OUT NOTHING: ITS ROWS AND THEIR CHARGE GO NOW, NOT WHEN THE QUERY IS CLOSED
          if (drains) {
            buffer.clear();
            if (eagerHeapLimit != null)
              eagerHeapLimit.release();
          }
          throw e;
        }

        // A row holding its own copy of a record the body of a later row wrote is lined up with the copy the transaction
        // wrote, so every row reads the writes of every row (issue #13141)
        if (drains)
          WrittenCopy.resolveRows(context, buffer);

        // One row at a time does not look ahead: asking the input for the next row could run a write of the step before it
        if (!oneRowAtATime && !hasMoreInput()) {
          finished = true;
          // EVERY INPUT ROW WAS PROCESSED: THE MATERIALIZED INPUT IS NOT NEEDED ANYMORE (THE UPSTREAM IS DRAINED)
          if (materializedInput != null) {
            materializedInput = null;
            releaseHeap();
          }
        }
      }

      @Override
      public void close() {
        ForeachStep.this.close();
      }
    };
  }

  /**
   * Executes the FOREACH body for a single input row.
   * Evaluates the list expression, then for each element, executes the inner clauses.
   */
  private void executeForeach(final Result inputRow, final CommandContext context) {
    // A label write of an earlier row (or of an earlier clause) may have replaced a record this row holds: the list is
    // evaluated against the live ones (issue #11764)
    final LabelReplacements labelReplacements = LabelReplacements.of(context);
    labelReplacements.redirect(inputRow);

    final Expression listExpr = foreachClause.getListExpression();
    final Object listValue = evaluator.evaluate(listExpr, inputRow, context);

    if (listValue == null)
      return;

    // Convert to iterable
    final Iterable<?> iterable;
    if (listValue instanceof Collection)
      iterable = (Collection<?>) listValue;
    else if (listValue instanceof Iterable)
      iterable = (Iterable<?>) listValue;
    else if (MultiValue.isSequenceArray(listValue))
      // Any array but a byte[] is a sequence, the same decision UNWIND takes: the stored value of an ARRAY_OF_* property or an
      // array passed as a parameter runs the body once per element, not once with the whole array bound to the variable
      iterable = MultiValue.getMultiValueIterable(listValue);
    else
      iterable = List.of(listValue);

    final String variable = foreachClause.getVariable();

    // The lightweight edges of the list are numbered before an iteration deletes any of them: a delete renumbers the
    // twins left in the list, and the dedup across iterations tells twins apart by their number (#10008)
    for (final Object element : iterable)
      if (element instanceof Edge edge && edge.getIdentity() instanceof LightEdgeRID light)
        light.getOccurrence();

    // Only a row holding a list or a map has somewhere a written record can hide from the per-name sync below, so only
    // such a row pays for recording the writes (issue #11684)
    final boolean recordWrites = holdsCollection(inputRow);
    final String hiddenOuter = nameOfHiddenOuterVariable(inputRow, variable);
    Map<RID, Document> written = null;

    final Object existingDeleted = context.getVariable(FOREACH_DELETED_SO_FAR_VAR);
    final DeleteStep.DeletedSoFar activeDeleted = activeDeletedSoFar(context);
    context.setVariable(FOREACH_DELETED_SO_FAR_VAR, activeDeleted);
    final DeletedReferences iterationReferences =
        activeDeleted == deletedSoFar ? deletedReferences : new DeletedReferences(activeDeleted); // NOPMD: by identity

    // Per-iteration deferred-delete batching: see DeleteStep.DEFERRED_DELETE_BATCH_VAR.
    final Object previousBatch = context.getVariable(DeleteStep.DEFERRED_DELETE_BATCH_VAR);
    // In the statement's transaction, which OpenCypherQueryEngine opens when the caller has none (issue #10190)
    try {
      // Every iteration runs the inner clauses on a plan of its own, so nothing that loops over the list checks the
      // statement's deadline or termination: checked here, once per element (issue #9680)
      final WorkGuard guard = WorkGuard.forCommandDeadline(context);
      for (final Object element : iterable) {
        guard.check();
        final ResultInternal iterationRow = new ResultInternal();
        for (final String prop : inputRow.getPropertyNames())
          iterationRow.setProperty(prop, inputRow.getProperty(prop));
        if (hiddenOuter != null)
          iterationRow.setProperty(hiddenOuter, inputRow.getProperty(variable));
        // The list was evaluated once, before the first iteration: an element an earlier iteration replaced ([n, n] with a
        // label write on x) is bound as its live record, not as the deleted original. The other bindings come from the
        // outer row, kept live below
        iterationRow.setProperty(variable, labelReplacements.resolveValue(element));
        // The outer row was copied as it was bound: what an earlier iteration deleted is read as deleted by this one too
        if (!activeDeleted.isEmpty())
          iterationReferences.mark(iterationRow);
        final long replacementsBefore = labelReplacements.getReplacementCount();

        final List<DeleteStep.DeferredDeleteTarget> deleteBatch = new ArrayList<>();
        context.setVariable(DeleteStep.DEFERRED_DELETE_BATCH_VAR, deleteBatch);
        try {
          written = executeInnerClauses(inputRow, iterationRow, hiddenOuter, recordWrites, written, context);

          DeleteStep.flushDeferredDeletes(context, deleteBatch, activeDeleted);
        } finally {
          context.setVariable(DeleteStep.DEFERRED_DELETE_BATCH_VAR, previousBatch);
        }

        // A label write in the body replaced the record under a new RID: every binding of the outer row that still holds
        // the original follows it, the ones the sync in executeInnerClauses does not reach included - a list, a map, a relationship
        // re-attached to the new record. Left behind, {@code [n]} kept the deleted original and a traversal from it missed
        // the relationship the write moved (issue #11670), as the CALL subquery already redirects its outer row. Walked only
        // after an iteration that replaced something, so a body without label writes costs nothing
        if (labelReplacements.getReplacementCount() != replacementsBefore)
          labelReplacements.redirect(inputRow);
      }
    } catch (final Exception e) {
      if (e instanceof RuntimeException re)
        throw re;
      throw new CommandExecutionException("FOREACH execution failed", e);
    } finally {
      context.setVariable(FOREACH_DELETED_SO_FAR_VAR, existingDeleted);
      // Every iteration of this input row ran its batch: what its bodies noted as about to be deleted is deleted. A FOREACH nested
      // in a body leaves them to the outermost one, whose own iteration may still hold targets it has not run
      if (existingDeleted == null)
        activeDeleted.clearDoomed();
    }

    // Once per input row rather than once per iteration: the list FOREACH iterates is usually the very list being
    // refreshed, and walking it after every element would make the loop quadratic
    if (written != null)
      RowAliases.propagateUpdates(inputRow, written);
  }

  /** @return what the statement's FOREACH loops deleted so far: the outermost loop's, shared by the ones nested in its body */
  private DeleteStep.DeletedSoFar activeDeletedSoFar(final CommandContext context) {
    return context.getVariable(FOREACH_DELETED_SO_FAR_VAR) instanceof DeleteStep.DeletedSoFar shared ? shared : deletedSoFar;
  }

  /**
   * The name an iteration carries the outer variable under when the loop variable hides it (issue #16032), or {@code null} when there is
   * none, or none that can hold a record. The two are different variables, but the outer one is still an alias of its record: carried
   * in the row, every step of the body refreshes it with the others when it writes, replaces or deletes that record through another name.
   * The name starts with a NUL character, which no name of a query does: a quoted name can hold any printable one, and a body that
   * declared the same name would write the outer variable. A loop nested in the body that hides the variable again takes the next free one.
   */
  private static String nameOfHiddenOuterVariable(final Result inputRow, final String variable) {
    if (!holdsRecords(inputRow.getProperty(variable)))
      return null;
    String name = HIDDEN_OUTER_PREFIX + variable;
    while (inputRow.hasProperty(name))
      name = HIDDEN_OUTER_PREFIX + name;
    return name;
  }

  private static boolean holdsCollection(final Result row) {
    if (!(row instanceof ResultInternal))
      return false;
    for (final String name : row.getPropertyNames()) {
      final Object value = row.getProperty(name);
      if (value instanceof List || value instanceof Map)
        return true;
    }
    return false;
  }

  /**
   * Copies what the FOREACH body changed on one of its output rows back onto the passed-through input row. A write clause
   * such as SET replaces the row's binding with a fresh {@link MutableDocument} (or, for a label change, a new vertex)
   * and points every other alias of the record at it ({@link RowAliases}); the outer input row still points at the
   * pre-mutation snapshot. Restricting the sync to names already present in the input row (as records or holders of
   * records) avoids leaking the loop variable or clause-bound temporaries into the query output (issue #5114).
   * <p>
   * The loop variable is never synced, even when the input row binds the same name: that name is another variable outside the
   * loop, and overwriting it made the clauses after the FOREACH read, and write, the last element of the list (issue #16032).
   * That one is synced from the name the iteration carried it under.
   * <p>
   * A path the input row carries is synced the same way, so
   * {@code FOREACH (item IN nodes(p) | SET item.value = 20) RETURN [x IN nodes(p) | x.value]} answers with the new value
   * (issue #10890), and so is a list or a map a nested FOREACH refreshed.
   * <p>
   * The source is the row the body's last clause produced, not the iteration row the body started from: a MERGE (or a
   * CREATE) copies the row it is given, so {@code FOREACH (x IN [1] | MERGE (m:Node {id: 3}) SET m.v = 99)} pointed the
   * outer {@code n} of the same node at the written record only on MERGE's copy (issue #11684).
   *
   * @param variable    the loop variable
   * @param hiddenOuter what {@link #nameOfHiddenOuterVariable} answered
   * @param target      the input row to update
   * @param start       the bindings the iteration started from: what the body did not change still holds them
   * @param out         an output row of the body
   * @param record      whether to record the records the body wrote, for {@link RowAliases#propagateUpdates}
   * @param written     the records recorded so far, or {@code null} if none
   *
   * @return the records recorded so far, or {@code null} if none
   */
  private static Map<RID, Document> propagateMutationsToInputRow(final String variable, final String hiddenOuter,
      final ResultInternal target, final Result start, final Result out, final boolean record, Map<RID, Document> written) {
    for (final String name : out.getPropertyNames()) {
      final Object innerValue = out.getProperty(name);
      final String outerName = name.equals(hiddenOuter) ? variable : name;
      final Object outerValue = start.getProperty(outerName);
      // Identity, not equals(): the written record has the same RID as the snapshot, so equals() would call them the same
      if (innerValue == outerValue) // NOPMD: identity on purpose, see the line above
        continue;
      // The loop variable and what the body bound count too: they are how a list element or a MERGE-bound node was written
      if (record && innerValue instanceof MutableDocument doc && doc.getIdentity() != null) {
        if (written == null)
          written = new HashMap<>();
        written.put(doc.getIdentity(), doc);
      }
      if (!name.equals(variable) && holdsRecords(outerValue) && holdsRecords(innerValue))
        target.setProperty(outerName, innerValue);
    }
    return written;
  }

  private static boolean holdsRecords(final Object value) {
    return value instanceof Document || value instanceof TraversalPath || value instanceof List || value instanceof Map;
  }

  /**
   * Executes the inner clauses of the FOREACH body for a single iteration row, then syncs what they changed back onto
   * the input row ({@link #propagateMutationsToInputRow}).
   * <p>
   * The clauses are wired into a chained pipeline (each step's input is the previous step's output)
   * instead of being run independently against the raw iteration row. This mirrors the main query
   * pipeline and is required so that variables bound by one write clause are visible to the following
   * clauses in the same body - e.g. {@code MERGE (a)-[r:MON]->(b) SET r.readback = true}, where SET
   * must see the relationship {@code r} bound by MERGE (issue #4994).
   *
   * @return the records the body wrote so far for this input row, or {@code null} if none was recorded
   */
  private Map<RID, Document> executeInnerClauses(final Result inputRow, final ResultInternal iterationRow,
      final String hiddenOuter, final boolean recordWrites, Map<RID, Document> written, final CommandContext context) {
    final List<ClauseEntry> clauses = foreachClause.getInnerClauses();
    if (clauses.isEmpty())
      return written;

    MatchedContent.of(context).bodyRuns(clauses);
    // Source step that provides the iteration row as the single input to the chain.
    AbstractExecutionStep tail = new AbstractExecutionStep(context) {
      private boolean consumed = false;

      @Override
      public ResultSet syncPull(final CommandContext ctx, final int nRecords) {
        if (consumed)
          return new IteratorResultSet(List.<ResultInternal>of().iterator());
        consumed = true;
        return new IteratorResultSet(List.of(iterationRow).iterator());
      }

      @Override
      public String getName() {
        return "ForeachInputStep";
      }

      @Override
      public String getType() {
        return getName();
      }

      @Override
      public String prettyPrint(final int depth, final int indent) {
        return "  ".repeat(Math.max(0, depth * indent)) + "+ FOREACH INPUT";
      }
    };

    for (final ClauseEntry clauseEntry : clauses) {
      final AbstractExecutionStep step = createStepForClause(clauseEntry, context);
      if (step == null)
        continue;
      step.setPrevious(tail);
      tail = step;
    }

    // Drain the chain to trigger the write side effects; bindings propagate through the pipeline.
    final ResultSet resultSet = tail.syncPull(context, 100);
    if (!(inputRow instanceof ResultInternal target)) {
      while (resultSet.hasNext())
        resultSet.next();
      return written;
    }

    // A body yields one row unless a MERGE matched several records. A row holds the iteration's starting binding for
    // every name its own writes did not touch, so each row is compared with that start, which the input row is until
    // something is synced onto it: only a second row makes it necessary to copy the start aside
    Result first = null;
    ResultInternal start = null;
    while (resultSet.hasNext()) {
      final Result out = resultSet.next();
      if (start == null) {
        if (first == null) {
          first = out;
          continue;
        }
        start = new ResultInternal();
        for (final String prop : inputRow.getPropertyNames())
          start.setProperty(prop, inputRow.getProperty(prop));
        written = propagateMutationsToInputRow(foreachClause.getVariable(), hiddenOuter, target, start, first, recordWrites, written);
      }
      written = propagateMutationsToInputRow(foreachClause.getVariable(), hiddenOuter, target, start, out, recordWrites, written);
    }
    if (start == null && first != null)
      written = propagateMutationsToInputRow(foreachClause.getVariable(), hiddenOuter, target, target, first, recordWrites, written);
    return written;
  }

  /**
   * Builds the execution step for a single inner clause (CREATE, SET, DELETE, MERGE, REMOVE, nested
   * FOREACH). Returns {@code null} for unsupported clause types.
   */
  private AbstractExecutionStep createStepForClause(final ClauseEntry clauseEntry, final CommandContext context) {
    final List<ClauseEntry> bodyClauses = foreachClause.getInnerClauses();
    switch (clauseEntry.getType()) {
      case CREATE:
        final CreateClause createClause = clauseEntry.getTypedClause();
        return new CreateStep(createClause, context, functionFactory);
      case SET:
        final SetClause setClause = clauseEntry.getTypedClause();
        return new SetStep(setClause, context, functionFactory, bodySelection.nestedBefore(bodyClauses, setClause));
      case DELETE:
        // Non-eager DeleteStep is safe here: "tail" (the chain's source, above) feeds exactly one row
        // per FOREACH iteration - a literal iterationRow, never a MATCH's row stream - so there is no
        // second row that could re-enumerate and dereference an entity this DELETE already removed
        // (the hazard MatchClause#hasDisconnectedPathPatterns() guards against; see issue #6491).
        final DeleteClause deleteClause = clauseEntry.getTypedClause();
        return new DeleteStep(deleteClause, context);
      case MERGE:
        final MergeClause mergeClause = clauseEntry.getTypedClause();
        return new MergeStep(mergeClause, context, functionFactory, bodySelection.nestedThrough(bodyClauses, mergeClause));
      case REMOVE:
        final RemoveClause removeClause = clauseEntry.getTypedClause();
        return new RemoveStep(removeClause, context, functionFactory, bodySelection.nestedBefore(bodyClauses, removeClause));
      case FOREACH:
        // eagerExecution is deliberately left off for a nested FOREACH rather than forgotten: the
        // chain built here is drained to exhaustion by executeInnerClauses() once per outer iteration,
        // so the nRecords cap never splits a nested body across two pulls in the first place.
        final ForeachClause nestedForeach = clauseEntry.getTypedClause();
        return new ForeachStep(nestedForeach, context, functionFactory, false, false,
            bodySelection.nestedBefore(bodyClauses, nestedForeach));
      default:
        return null;
    }
  }

  /** Called when this step ends the statement: nothing reads its rows, so it does not hold them until every row has written. */
  public void streamRows() {
    streamsRows = true;
  }

  /**
   * Called when no clause after this one reads what the body writes but one of them writes too: the rows are handed out one at a
   * time as the body runs for them, so the body of a row and the writes the clauses after it make for that row run before the next
   * row, in the order of the rows, as in Neo4j (issue #14476).
   */
  public void streamRowsOneAtATime() {
    streamsRows = true;
    oneRowAtATime = true;
  }

  private void releaseHeap() {
    if (heapLimit != null)
      heapLimit.release();
  }

  @Override
  public void close() {
    deletedReferences.clear();
    releaseHeap();
    if (eagerHeapLimit != null)
      eagerHeapLimit.release();
    super.close();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    final String ind = "  ".repeat(Math.max(0, depth * indent));
    builder.append(ind);
    builder.append("+ FOREACH (");
    builder.append(foreachClause.getVariable());
    builder.append(" IN ");
    builder.append(foreachClause.getListExpression().getText());
    builder.append(")");
    if (context.isProfiling())
      builder.append(" (").append(getCostFormatted()).append(")");
    return builder.toString();
  }
}
