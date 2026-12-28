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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DeferredExistenceChecks;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.MapExpression;
import com.arcadedb.query.opencypher.ast.MergeClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.SetClause;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.executor.CreatedReadonlyRecords;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.CypherValues;
import com.arcadedb.query.opencypher.executor.CypherVertexReload;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.executor.HeldCollectionRefresher;
import com.arcadedb.query.opencypher.executor.LabelReplacements;
import com.arcadedb.query.opencypher.executor.MatchedContent;
import com.arcadedb.query.opencypher.executor.SelectionPredicates;
import com.arcadedb.query.opencypher.executor.WrittenCopy;
import com.arcadedb.query.opencypher.parser.CypherASTBuilder;
import com.arcadedb.query.opencypher.temporal.CypherTemporalValue;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.index.ConsistentKeyLookup;
import com.arcadedb.index.FloatingKeyBound;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.TypeHierarchy;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Execution step for MERGE clause.
 * Ensures a pattern exists: matches if present, creates if not.
 * <p>
 * Examples:
 * - MERGE (n:Person {name: 'Alice'}) - finds or creates person
 * - MERGE (a)-[r:KNOWS]->(b) - finds or creates relationship
 * <p>
 * MERGE is an "upsert" operation (update or insert).
 * <p>
 * The ON CREATE SET / ON MATCH SET sub-clauses are applied by {@link SetClauseApplier}, the same implementation the
 * stand-alone SET step uses.
 */
public class MergeStep extends AbstractExecutionStep {
  /** The far end of a relationship a MERGE created together with it, in the key of {@link #registerMergedEdgeToCreatedNode}. */
  private static final RID CREATED_END = new RID(-2, -2);
  /**
   * The far end of a relationship a MERGE created between two nodes that existed, in the key it marks for each of its ends and that
   * {@link #registerMergedEdgeToCreatedNode} checks (issue #11660).
   */
  private static final RID EXISTING_END = TransactionContext.MERGED_EDGE_EXISTING_END;

  // Internal row flags, removed before a row leaves the step
  private static final String WAS_CREATED        = "  wasCreated";
  private static final String CREATE_SET_FOLDED  = "  createSetFolded";

  private final MergeClause        mergeClause;
  private final ExpressionEvaluator evaluator;
  private final SetClauseApplier    setApplier;
  private final SelectionPredicates selection;
  // The SET clause that follows this MERGE and that this step applies itself (issue #8735), and what that takes
  private       SetClause           absorbedSet;
  private       SetClauseApplier    absorbedSetApplier;
  // The statement's record of the nodes and relationships it created whose type has a READONLY property (issue #14551), resolved on
  // the first creation
  private       CreatedReadonlyRecords createdRecords;
  // The ON CREATE SET (and absorbed SET) items written with a created node, resolved once, on the first creation
  private       boolean             createItemsResolved;
  private       List<SetClause.SetItem> createItems;
  // Whether the last node createPatternVertex created took the SET items it was handed in its first save (issue #13481)
  private       boolean             lastCreateFolded;
  // Display-only: the index the last node lookup read, for the profile (issue #11576). Written per row by the one thread running
  // the step, read by prettyPrint after it
  private       String              usedIndexName;
  // THE ROWS A DRAINING WRITE HOLDS UNTIL IT HANDS THEM OUT, UNDER THE PER-OPERATION CAP AND THE HEAP BUDGET OF ALL THE QUERIES,
  // AS EAGERSTEP HOLDS THEM (ISSUE #12656). ON THE STEP: THE CLOSE() OF A QUERY REACHES THE STEPS, NOT THEIR RESULT SETS
  private       OperationHeapLimit  heapLimit;
  // No clause after this one reads the rows: they are handed out as they are written, one pull batch at a time (issue #12656)
  private       boolean             streamsRows;
  // A clause after this one writes too: each row is handed out once written, so the rows reach it in their order (#13120)
  private       boolean             oneRowAtATime;
  // The index the last call of tryFindByIndex read, null when it read none. Set by every call, read right after it (issue #12483)
  private       TypeIndex           lastLookupIndex;
  // The index that answered the existence check of the path the last findAllMatchingPaths looked for, null when a walk did. Set by
  // every call, read by mergePathAll right after it (issue #12483)
  private       TypeIndex           existenceIndex;
  // The type tryFindRelationshipByIndex last asked whether the user may read every record an index of it can load, the schema version
  // of then, and the answer (issue #12483)
  private       DocumentType        readCheckedType;
  private       long                readCheckedSchemaVersion;
  private       boolean             readCheckedAnswer;
  // The deadline and the termination of the statement, asked by the loops that match a row's pattern: a row's match is one call,
  // past every check between rows. Set, with the count of steps taken, by every executeMerge, the one entry of the match
  private       WorkGuard           matchGuard;
  private       int                 matchSteps;

  public MergeStep(final MergeClause mergeClause, final CommandContext context,
                   final CypherFunctionFactory functionFactory) {
    this(mergeClause, context, functionFactory, SelectionPredicates.NONE);
  }

  /**
   * @param selection the predicates that selected the records the actions of the MERGE (and a SET it absorbs) write: those of the
   *                  clauses before it and of its own pattern, evaluated again on a target reloaded with changed content (#12593)
   */
  public MergeStep(final MergeClause mergeClause, final CommandContext context,
                   final CypherFunctionFactory functionFactory, final SelectionPredicates selection) {
    super(context);
    this.mergeClause = mergeClause;
    this.evaluator = new ExpressionEvaluator(functionFactory);
    this.selection = selection;
    this.setApplier = SetClauseApplier.forMergeAction(context, this.evaluator, selection);
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    final boolean hasInput = prev != null;

    return new ResultSet() {
      private ResultSet prevResults = null;
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex = 0;
      private boolean finished = false;
      private boolean mergedStandalone = false;
      // Tracks the vertices an ON CREATE/ON MATCH SET n:Label replaced, so a node relabelled while processing one
      // row is not still the deleted original when a later row - or a second alias of the same row - reaches it.
      // Same reasoning, same class and same statement-wide scope as SetStep and RemoveStep (issues #6312, #6313,
      // #6977).
      private final LabelReplacements labelReplacements = LabelReplacements.of(context);

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size()) {
          return true;
        }

        if (finished) {
          return false;
        }

        // Fetch more results
        fetchMore(nRecords);
        return bufferIndex < buffer.size();
      }

      @Override
      public Result next() {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        final Result result = buffer.get(bufferIndex++);
        // A LATER row of the same batch may have replaced a record this row holds after this row was merged: served with
        // the live records, not the deleted ones (issue #10614). Free while the statement replaced nothing
        labelReplacements.redirect(result);
        if (heapLimit != null && bufferIndex == buffer.size()) {
          // EVERY ROW WAS SERVED: THE BUFFER IS NOT NEEDED ANYMORE, EVEN IF THE CONSUMER KEEPS THE RESULT SET OPEN
          buffer.clear();
          bufferIndex = 0;
          releaseHeap();
        }
        return result;
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;

        if (hasInput) {
          // Chained MERGE: merge for each input result
          if (prevResults == null) {
            prevResults = prev.syncPull(context, nRecords);
          }

          // A MERGE that writes properties runs for every row before it hands out the first one (issue #12656)
          final boolean writesForEveryRowFirst = drainsBeforeHandingOut();
          final boolean writesProperties = writesPropertiesOrLabels();
          // The drain is one uninterrupted region the statement-level deadline check cannot reach, as in EagerStep (#6266)
          final WorkGuard guard = writesForEveryRowFirst ? WorkGuard.forCommandDeadline(context) : null;
          if (writesForEveryRowFirst)
            heapLimit = OperationHeapLimit.of(context, "MERGE read/write barrier");
          try {
            while ((writesForEveryRowFirst || buffer.size() < (oneRowAtATime ? 1 : n)) && prevResults.hasNext()) {
              if (guard != null)
                guard.check();
              final Result inputResult = prevResults.next();
              final long begin = context.isProfiling() ? System.nanoTime() : 0;
              try {
                if (context.isProfiling())
                  rowCount++;

                // An earlier row's ON CREATE / ON MATCH label write may have replaced a node this row is bound to, which a
                // pattern of the MERGE then starts from: merged against the live record, not the deleted one (issue #13655).
                // Free while the statement replaced nothing
                labelReplacements.redirect(inputResult);
                // ...and a node the pattern only reads ({v: x.c}), or reads through a list or a map the row holds
                // ({v: held.n.c}), is read as the earlier rows left it, not as the row got it (issue #14500). Only a MERGE that
                // writes properties or labels can leave one different, and only once the transaction has written something: a
                // plain MERGE, and the rows before the first write, pay nothing. The row comes from an earlier step and has no
                // map of written records of this clause, so the transaction's own copy is the only one to line it up with
                if (writesProperties && WrittenCopy.resolves(context)) {
                  SetClauseApplier.alignAliasesWithWrittenDocs(inputResult, Map.of(), context);
                  HeldCollectionRefresher.of(context).refresh(inputResult);
                }
                final List<Result> mergedResults = executeMerge(inputResult, labelReplacements);
                buffer.addAll(mergedResults);
                if (heapLimit != null)
                  for (final Result merged : mergedResults)
                    heapLimit.add(buffer.size(), merged);
              } finally {
                if (context.isProfiling())
                  cost += System.nanoTime() - begin;
              }
            }
          } catch (final RuntimeException | Error e) {
            // A FAILED DRAIN HANDS OUT NOTHING: ITS ROWS AND THEIR CHARGE GO NOW, NOT WHEN THE QUERY IS CLOSED
            buffer.clear();
            releaseHeap();
            throw e;
          }

          if (!prevResults.hasNext()) {
            finished = true;
          }
          // When several rows bind the same node, the clauses after the MERGE read the ON CREATE / ON MATCH SET of every
          // row, as on Neo4j (issue #12627): a row that created the pattern holds its own copy of a bound endpoint, which the
          // write of a later row did not reach, so it is lined up with the copy the transaction wrote (issue #12656)
          if (writesForEveryRowFirst)
            WrittenCopy.resolveRows(context, buffer);
        } else {
          // Standalone MERGE: merge once
          if (!mergedStandalone) {
            final long begin = context.isProfiling() ? System.nanoTime() : 0;
            try {
              if (context.isProfiling())
                rowCount++;

              final List<Result> mergedResults = executeMerge(null, labelReplacements);
              buffer.addAll(mergedResults);
              mergedStandalone = true;
            } finally {
              if (context.isProfiling())
                cost += System.nanoTime() - begin;
            }
          }
          finished = true;
        }
      }

      @Override
      public void close() {
        MergeStep.this.close();
      }
    };
  }

  /**
   * Whether the MERGE runs for its whole input before it hands out a row: it writes properties or labels besides the pattern it
   * merges (an ON CREATE SET, an ON MATCH SET or a SET it absorbed), and a clause after it reads its rows. As Neo4j's
   * {@code Eager} does: a row is never read before a later row binding the same node has written it, however many pull batches
   * the input takes (issue #12656). The plain MERGE, and one that ends the statement, keep streaming.
   */
  private boolean drainsBeforeHandingOut() {
    return !streamsRows && writesPropertiesOrLabels();
  }

  /**
   * Whether the MERGE writes properties or labels of the records it binds besides the pattern it merges: an ON CREATE SET, an ON
   * MATCH SET or a SET it absorbed. Only then can an earlier row of the MERGE leave a record a later row reads different from
   * the copy that row holds (issue #14500): a plain MERGE only creates records, and reads no write of its own.
   */
  private boolean writesPropertiesOrLabels() {
    return mergeClause.hasOnCreateSet() || mergeClause.hasOnMatchSet() || absorbedSet != null;
  }

  /**
   * Executes the MERGE operation: tries to match all, creates if none found.
   * In Cypher, MERGE returns ALL matching elements (one row per match),
   * or creates one element if no match exists.
   * <p>
   * Runs in {@code database.transaction(..., true)}, which joins the statement's transaction: the caller's, or the one
   * {@code OpenCypherQueryEngine} opens around a write statement when the caller has none (issue #10190), so a conflict
   * re-runs the whole statement from committed state rather than this row alone (issue #6367 retried the row, which owned
   * its transaction then, and a MERGE over several pairs conflicted with the rows it had already committed).
   *
   * @param inputResult input result from previous step (may be null for standalone MERGE)
   * @return list of results containing matched or created elements
   */
  private List<Result> executeMerge(final Result inputResult, final LabelReplacements labelReplacements) {
    matchGuard = WorkGuard.forCommandDeadline(context);
    matchSteps = 0;
    // Dynamic labels - MERGE (n:$($label) {...}) - are evaluated for this row first, so the match and the create below see static ones (issue #10683)
    final PathPattern pathPattern = DynamicNodeLabels.resolve(mergeClause.getPathPattern(), inputResult, evaluator, context, "MERGE");

    // A path variable an earlier clause bound to null (an unmatched OPTIONAL MATCH) is not a free variable: the pattern
    // has no endpoint there, and the statement fails as on Neo4j. The row used to be dropped in silence (issue #10191)
    // An endpoint bound to a bare RID is resolved to its vertex here, and handed to the walk in its place below
    final Vertex[] boundEndpoints;
    if (inputResult != null && !pathPattern.isSingleNode())
      boundEndpoints = checkBoundPathVariables(pathPattern, inputResult);
    else {
      boundEndpoints = null;
      // A single node is no endpoint. The validator refuses one an earlier clause bound, and a null is still dropped
      final String variable = pathPattern.getFirstNode().getVariable();
      if (inputResult != null && variable != null && inputResult.hasProperty(variable) && inputResult.getProperty(variable) == null)
        return List.of();
    }

    final Database database = context.getDatabase();
    final QueryStatistics stats = context.getStatistics();
    final QueryStatistics statsSnapshot = stats.copy();
    // labelReplacements is statement-wide (shared across every row this MergeStep processes and with every
    // other label write of the same statement, see the field Javadoc), so only the entries a FAILED attempt
    // of THIS row added must be undone on retry - entries an earlier, already-committed row recorded, here
    // or in another step, are still live and must survive. Snapshotting here,
    // once per row before the first attempt, and restoring it at the top of every attempt (including the
    // first, a no-op there) does exactly that.
    final LabelReplacements.Snapshot labelReplacementsSnapshot = labelReplacements.copy();
    final AtomicReference<List<Result>> resultsRef = new AtomicReference<>();

    // Released once the row is done, whatever the outcome: the map journals what it records only while a snapshot is live
    try {
      database.transaction(() -> {
        // database.transaction retries this block on MVCC/duplicate-key conflict; reset the counters
        // to the pre-attempt snapshot so a retried attempt does not double-count matches/creations,
        // mirroring CreateStep.createPatterns().
        stats.restore(statsSnapshot);
        // A failed attempt's ON CREATE/ON MATCH SET n:Label (applySetClause's LABELS branch) can call
        // labelReplacements.replace(), which both writes records and remembers the move. The transaction
        // rollback undoes the writes; without this, the stale mapping would still point the retried
        // attempt at a vertex whose creation was just rolled back.
        labelReplacements.restore(labelReplacementsSnapshot);

        // Create base result and copy input properties if present
        final ResultInternal baseResult = new ResultInternal();
        if (inputResult != null) {
          for (final String prop : inputResult.getPropertyNames()) {
            baseResult.setProperty(prop, inputResult.getProperty(prop));
          }
        }
        // The walk and the creation recognize a bound endpoint by its Vertex: one bound to a bare RID becomes its vertex
        if (boundEndpoints != null)
          for (int i = 0; i < boundEndpoints.length; i++)
            if (boundEndpoints[i] != null)
              baseResult.setProperty(pathPattern.getNode(i).getVariable(), boundEndpoints[i]);

        final List<Result> results;
        if (pathPattern.isSingleNode())
          results = mergeSingleNodeAll(pathPattern, baseResult);
        else
          results = mergePathAll(pathPattern, baseResult);

        MatchedContent.of(context).merged(mergeClause);
        // Apply ON CREATE SET or ON MATCH SET to each result
        for (final Result r : results) {
          matchStep();
          final boolean wasCreated = Boolean.TRUE.equals(r.getProperty(WAS_CREATED));
          final boolean createSetFolded = Boolean.TRUE.equals(r.getProperty(CREATE_SET_FOLDED));
          // Remove internal flags
          if (r instanceof ResultInternal) {
            ((ResultInternal) r).removeProperty(WAS_CREATED);
            ((ResultInternal) r).removeProperty(CREATE_SET_FOLDED);
          }
          // A node whose ON CREATE SET was folded into its first save (issue #8735) already carries it
          // Repeated ON CREATE / ON MATCH SET clauses are separate SETs, each reading the writes of the previous (#11691)
          if (wasCreated && !createSetFolded && mergeClause.hasOnCreateSet())
            applySetClauses(mergeClause.getOnCreateActions(), (ResultInternal) r, labelReplacements);
          else if (!wasCreated && mergeClause.hasOnMatchSet())
            applySetClauses(mergeClause.getOnMatchActions(), (ResultInternal) r, labelReplacements);
          // The SET this step absorbed, for a row whose node was not created with it (issue #8735)
          if (absorbedSet != null && !createSetFolded)
            // A fresh map per row, as applySetClause does: the folded shape never reads the node, so nothing has to be read
            // back through an earlier write, and a step-wide map would retain a document per matched node
            absorbedSetApplier.apply(absorbedSet, r, new HashMap<>(), labelReplacements);
        }

        resultsRef.set(results);
      }, true);
    } finally {
      labelReplacements.release(labelReplacementsSnapshot);
    }

    return resultsRef.get();
  }

  /**
   * One step of the match of a row: a record, an index entry or an edge-list entry the match looks at. Asks the deadline and the
   * termination of the statement every so often, and at the first step of each row.
   */
  private void matchStep() {
    matchGuard.checkPeriodically(matchSteps++);
  }

  /**
   * Merges a single node, returning ALL matching nodes or creating one.
   * MERGE returns one row per matching node, or creates if none match.
   */
  private List<Result> mergeSingleNodeAll(final PathPattern pathPattern, final ResultInternal baseResult) {
    final NodePattern nodePattern = pathPattern.getFirstNode();
    final String variable = nodePattern.getVariable();

    // Only check for already-bound variable when explicitly named by the user.
    // Anonymous MERGE nodes (no variable) should always search for matches.
    if (variable != null) {
      final Object existing = baseResult.getProperty(variable);
      if (existing instanceof Vertex bound) {
        // No query reaches this today - the semantic validator refuses a single-node MERGE naming a variable an
        // earlier clause bound - but the row still describes a path if one ever does, so bind it here rather
        // than leave the variable unset behind a check that only holds as long as the validator does.
        baseResult.setProperty(WAS_CREATED, false);
        bindSingleNodePath(baseResult, pathPattern, bound);
        return List.of(baseResult);
      }
    }

    // Find ALL matching nodes
    final List<Vertex> matches = findAllNodes(nodePattern, baseResult);

    if (!matches.isEmpty())
      return buildMatchResults(matches, pathPattern, baseResult);

    // No match - create one.  If a UNIQUE-index collision is raised on create
    // (issue #4351: another row in the same batch/transaction already produced
    // the same key, or a concurrent transaction did), re-run the match so MERGE
    // keeps its atomic match-or-create semantics instead of surfacing the raw
    // DuplicatedKeyException.
    try {
      // Issue #8735: an ON CREATE SET that only assigns properties of the node is written with the node, in its
      // first save, instead of growing the saved record in its page with a second write.
      final List<SetClause.SetItem> folded = foldableCreateItems(nodePattern);
      final Vertex vertex = createVertex(nodePattern, baseResult, folded);
      // A before-create listener refused the node (issue #14698): the row is dropped, as CREATE drops it and as SQL answers no row
      // for a refused record, so no clause after this one sees a node that does not exist
      if (vertex.getIdentity() == null) {
        // ...and a row that answers nothing never reaches the statement's own deadline check, which is asked per answered row: the
        // deadline and the termination are asked here, so rows that are all refused do not run past them
        matchGuard.check();
        return List.of();
      }
      if (variable != null)
        baseResult.setProperty(variable, vertex);
      baseResult.setProperty(WAS_CREATED, true);
      // A label that could not be folded leaves the whole SET to the applier, for this node (issue #13481)
      if (folded != null && lastCreateFolded)
        baseResult.setProperty(CREATE_SET_FOLDED, true);
      bindSingleNodePath(baseResult, pathPattern, vertex);
      return List.of(baseResult);
    } catch (final DuplicatedKeyException e) {
      final List<Vertex> retryMatches = findAllNodes(nodePattern, baseResult);
      if (retryMatches.isEmpty())
        throw e;
      return buildMatchResults(retryMatches, pathPattern, baseResult);
    }
  }

  /** Binds {@code MERGE p = (a {num: 1})} - a zero-length path over the single node the pattern merged. */
  private void bindSingleNodePath(final ResultInternal result, final PathPattern pathPattern, final Vertex vertex) {
    final Object[] trace = newPathTrace(pathPattern);
    tracePathElement(trace, 0, vertex);
    addPathBinding(result, pathPattern, trace);
  }

  private List<Result> buildMatchResults(final List<Vertex> matches, final PathPattern pathPattern,
      final ResultInternal baseResult) {
    final String variable = pathPattern.getFirstNode().getVariable();
    final List<Result> results = new ArrayList<>(matches.size());
    for (final Vertex v : matches) {
      matchStep();
      final ResultInternal r = copyResult(baseResult);
      if (variable != null)
        r.setProperty(variable, v);
      r.setProperty(WAS_CREATED, false);
      bindSingleNodePath(r, pathPattern, v);
      results.add(r);
    }
    return results;
  }

  /**
   * Merges a path, returning ALL matching paths or creating one.
   * Unbound endpoint variables are resolved via edge traversal only — never by
   * independent node lookup — so an unbound label-only endpoint is not silently
   * mapped to an unrelated existing node (fix for issue #3998).
   */
  private List<Result> mergePathAll(final PathPattern pathPattern, final ResultInternal baseResult) {
    final List<Result> found = findAllMatchingPaths(pathPattern, baseResult);
    if (!found.isEmpty())
      return found;
    final TypeIndex answeredBy = existenceIndex;

    // Issue #4351: when path creation collides on a UNIQUE index (most often a
    // node endpoint already inserted earlier in the same batch), re-run the
    // path match so MERGE preserves its atomic match-or-create semantics.
    try {
      return createNewPath(pathPattern, baseResult, answeredBy);
    } catch (final DuplicatedKeyException e) {
      final List<Result> retry = findAllMatchingPaths(pathPattern, baseResult);
      if (retry.isEmpty())
        throw e;
      return retry;
    }
  }

  /**
   * Finds all complete existing paths that match {@code pathPattern}.
   * Traversal starts from any already-bound anchor node and follows edges to
   * discover the remaining pattern; unbound intermediate and endpoint nodes are
   * matched by label/property only after being reached via a qualifying edge.
   * <p>
   * If a bound anchor exists at any position other than index 0 (e.g.
   * {@code MERGE (n)-[:in]->(parent)} where {@code parent} is already bound by
   * a preceding MATCH), traversal starts at that anchor and walks the path
   * outward via the anchor's incident edges (O(degree)) instead of doing a
   * full edge-type scan (O(total edges of type)) - fix for issue #4226.
   * <p>
   * When the pattern is a single-relationship path and the unbound endpoint has
   * properties covered by an index, the walker switches to an index seek over
   * the unbound side and verifies the edge to the anchor. This keeps the per-
   * MERGE cost independent of the anchor's degree (reopened follow-up for
   * issue #4226: the production scenario has parents that accumulate thousands
   * of children over time and the anchor walk became O(parent.degree) per
   * MERGE).
   */
  private List<Result> findAllMatchingPaths(final PathPattern pathPattern, final ResultInternal baseResult) {
    final List<Result> results = new ArrayList<>();
    existenceIndex = null;

    final int anchorIdx = findBoundAnchorIndex(pathPattern, baseResult);
    if (anchorIdx < 0) {
      // No bound anchor: the existing forward walker scans the relevant edge
      // type. The optimizer's MATCH-path is responsible for index-based seeds.
      traverseFromNode(pathPattern, 0, null, copyResult(baseResult), newPathTrace(pathPattern), results);
      return results;
    }

    // Prefer an index seek over the unbound endpoint when the schema offers
    // one; falls back to the anchor walk when no usable index exists.
    if (tryFindPathByIndexSeek(pathPattern, anchorIdx, baseResult, results))
      return results;

    // Both ends bound: the relationship's own index, when its type has one covering the pattern's properties (issue #12483)
    existenceIndex = tryFindRelationshipByIndex(pathPattern, baseResult, results);
    if (existenceIndex != null)
      return results;

    if (anchorIdx == 0) {
      // Anchor is at the start: the forward walker already picks up the
      // binding from currentResult and walks the anchor's outgoing edges.
      traverseFromNode(pathPattern, 0, null, copyResult(baseResult), newPathTrace(pathPattern), results);
      return results;
    }

    // #6461: reload before walking its edges below - see reloadAnchorVertex.
    final Vertex anchorVertex = reloadAnchorVertex((Vertex) baseResult.getProperty(pathPattern.getNode(anchorIdx).getVariable()));
    traverseFromAnchor(pathPattern, anchorIdx, anchorVertex, copyResult(baseResult), results);
    return results;
  }

  /**
   * Single-edge MERGE optimization: if the unbound endpoint exposes properties
   * covered by an index, seek the candidates via the index and verify the edge
   * to the bound anchor instead of walking every incident edge of the anchor.
   * <p>
   * Returns {@code true} when the index path was applied (regardless of how
   * many matches it produced; an empty result means no matching path exists
   * and {@link #mergePathAll(PathPattern, ResultInternal)} should create the
   * pattern). Returns {@code false} when no usable index was found, so the
   * caller falls back to the anchor walk.
   */
  private boolean tryFindPathByIndexSeek(final PathPattern pathPattern, final int anchorIdx,
      final ResultInternal baseResult, final List<Result> results) {
    if (pathPattern.getRelationshipCount() != 1)
      return false; // longer paths fall back to anchor walk

    final int unboundIdx = anchorIdx == 0 ? 1 : 0;
    final NodePattern unboundPattern = pathPattern.getNode(unboundIdx);

    // The candidate side must carry exactly one label so we know which type to
    // look up; multi-label patterns and label-less nodes can't drive an index.
    if (!unboundPattern.hasLabels() || unboundPattern.getLabels().size() != 1)
      return false;
    if (!unboundPattern.hasProperties())
      return false;

    // If the user pre-bound the candidate variable to a vertex, both ends are
    // known: let the anchor walk verify the edge connecting them.
    if (unboundPattern.getVariable() != null) {
      final Object existing = baseResult.getProperty(unboundPattern.getVariable());
      if (existing instanceof Vertex)
        return false;
    }

    final RelationshipPattern relPattern = pathPattern.getRelationship(0);
    if (!relPattern.hasTypes())
      return false; // can't filter candidate's edges without a relationship type

    final String label = unboundPattern.getLabels().get(0);
    if (!context.getDatabase().getSchema().existsType(label))
      return false;

    final DocumentType type = context.getDatabase().getSchema().getType(label);
    if (type == null)
      return false;

    final Map<String, Object> unboundProps = evaluateMatchProperties(unboundPattern.getProperties(), baseResult);
    final Iterator<Identifiable> indexIter = tryFindByIndex(type, label, unboundProps);
    if (indexIter == null)
      return false; // no usable index, fall back to anchor walk

    final NodePattern anchorPattern = pathPattern.getNode(anchorIdx);
    final Vertex anchorVertex = (Vertex) baseResult.getProperty(anchorPattern.getVariable());
    if (!matchesNodePattern(anchorVertex, anchorPattern, baseResult))
      return true; // anchor doesn't satisfy its own constraints: no paths exist

    final String relType = relPattern.getFirstType();
    final Map<String, Object> relProps = relPattern.hasProperties()
        ? evaluateMatchProperties(relPattern.getProperties(), baseResult) : null;
    final Direction dir = relPattern.getDirection();

    final List<Edge> matchingEdges = new ArrayList<>(2);
    while (indexIter.hasNext()) {
      matchStep();
      final Identifiable identifiable = indexIter.next();
      if (identifiable == null)
        continue;
      final Vertex candidate = resolveVertex(identifiable);
      if (candidate == null)
        continue;

      // tryFindByIndex enforces leftmost-prefix coverage; the query may carry
      // extra properties or labels not in the index, so re-verify the node.
      if (!matchesNodePattern(candidate, unboundPattern, baseResult))
        continue;

      // One path per relationship between the two nodes: parallel relationships are as many matches (issue #13137)
      matchingEdges.clear();
      collectEdgesBetweenForMerge(candidate, anchorVertex, unboundIdx, dir, relType, relProps, matchingEdges);
      for (final Edge matchingEdge : matchingEdges) {
        final ResultInternal r = copyResult(baseResult);
        if (anchorPattern.getVariable() != null)
          r.setProperty(anchorPattern.getVariable(), anchorVertex);
        if (unboundPattern.getVariable() != null)
          r.setProperty(unboundPattern.getVariable(), candidate);
        if (relPattern.getVariable() != null)
          r.setProperty(relPattern.getVariable(), matchingEdge);
        r.setProperty(WAS_CREATED, false);

        final Object[] trace = newPathTrace(pathPattern);
        tracePathElement(trace, 2 * anchorIdx, anchorVertex);
        tracePathElement(trace, 2 * unboundIdx, candidate);
        tracePathElement(trace, 1, matchingEdge);
        addPathBinding(r, pathPattern, trace);
        results.add(r);
      }
    }

    return true;
  }

  /**
   * The existence check of a relationship between two bound nodes answered from an exact-key index of its type that the pattern's
   * properties cover whole, instead of a walk of an edge list (issue #12483). The walk recorded a read of the head of the list it
   * walked, and any relationship a concurrent transaction gave either node, to any other node, moved that head and refused the
   * MERGE at commit (#12320): a bulk load of relationships with unique keys between shared vertices was refused about twice per
   * committed batch, and eight writers loaded about four times slower than one. The index read leaves the lists alone.
   * <p>
   * What the walk's refusal protected, the same relationship created by a concurrent transaction, is kept by the registry of
   * #11482: the commit of every relationship of a type with such an index marks its key, whatever statement created it and with
   * the values it is committed with, and a relationship this MERGE creates checks that key ({@link #createPatternEdge}).
   * <p>
   * Not taken, and the walk answers: a prefix of an index (the registry key is the index's whole key), a null among the values
   * (no relationship is indexed under it), a user who may not read the type (the walk refuses whether or not the value exists, a
   * seek would refuse only when it does, see {@link SecurityHelper#canAccessType}).
   *
   * @return the index that answered, with every matching path added to {@code results}, or null when none did
   */
  private TypeIndex tryFindRelationshipByIndex(final PathPattern pathPattern, final ResultInternal baseResult,
      final List<Result> results) {
    if (pathPattern.getRelationshipCount() != 1)
      return null;
    final RelationshipPattern relPattern = pathPattern.getRelationship(0);
    if (!relPattern.hasTypes() || relPattern.getTypes().size() != 1 || !relPattern.hasProperties() || relPattern.isVariableLength())
      return null;
    final NodePattern leftPattern = pathPattern.getNode(0);
    final NodePattern rightPattern = pathPattern.getNode(1);
    if (leftPattern.getVariable() == null || rightPattern.getVariable() == null)
      return null;
    if (!(baseResult.getProperty(leftPattern.getVariable()) instanceof Vertex left) || left.getIdentity() == null
        || !(baseResult.getProperty(rightPattern.getVariable()) instanceof Vertex right) || right.getIdentity() == null)
      return null;

    final String relType = relPattern.getFirstType();
    final Schema schema = context.getDatabase().getSchema();
    if (!schema.existsType(relType) || !(schema.getType(relType) instanceof EdgeType type))
      return null;
    // asked again only when the type or the schema changed: the user of a statement does not change while it runs, a hierarchy can
    final long schemaVersion = schema.getEmbedded().getVersion();
    if (type != readCheckedType || schemaVersion != readCheckedSchemaVersion) {
      readCheckedType = type;
      readCheckedSchemaVersion = schemaVersion;
      readCheckedAnswer = canReadEveryRecordAnIndexOfCanAnswer(type);
    }
    if (!readCheckedAnswer)
      return null;

    final Map<String, Object> relProps = evaluateMatchProperties(relPattern.getProperties(), baseResult);
    final Iterator<Identifiable> candidates = tryFindByIndex(type, relType, relProps, true);
    if (candidates == null)
      return null;
    final TypeIndex index = lastLookupIndex;

    if (!matchesNodePattern(left, leftPattern, baseResult) || !matchesNodePattern(right, rightPattern, baseResult))
      // an end does not satisfy its own constraints: no path exists
      return index;

    final RID leftRid = left.getIdentity();
    final RID rightRid = right.getIdentity();
    final Direction dir = relPattern.getDirection();
    while (candidates.hasNext()) {
      matchStep();
      final Identifiable identifiable = candidates.next();
      if (identifiable == null)
        continue;
      final Edge edge;
      try {
        edge = identifiable.asEdge(true);
      } catch (final RecordNotFoundException e) {
        // an entry of a relationship deleted since the index was written: the walk would not reach it either
        continue;
      }
      final boolean forward = leftRid.equals(edge.getOut()) && rightRid.equals(edge.getIn());
      final boolean backward = rightRid.equals(edge.getOut()) && leftRid.equals(edge.getIn());
      if (!(dir == Direction.OUT ? forward : dir == Direction.IN ? backward : forward || backward))
        continue;
      // the index covers the properties of its key, the pattern can name more
      if (!matchesProperties(edge, relProps))
        continue;

      final ResultInternal r = copyResult(baseResult);
      if (relPattern.getVariable() != null)
        r.setProperty(relPattern.getVariable(), edge);
      r.setProperty(WAS_CREATED, false);
      final Object[] trace = newPathTrace(pathPattern);
      tracePathElement(trace, 0, left);
      tracePathElement(trace, 2, right);
      tracePathElement(trace, 1, edge);
      addPathBinding(r, pathPattern, trace);
      results.add(r);
    }
    return index;
  }

  /**
   * Whether the user may read every record an index lookup for {@code type} can load: those of the type and of its subtypes, and,
   * through an index a super type declares, those of that super type and of every type under it, siblings included, which the lookup
   * loads before it filters them by label. So the whole hierarchy under each root super type. Per type, so the answer does not
   * depend on the value looked up.
   */
  private boolean canReadEveryRecordAnIndexOfCanAnswer(final DocumentType type) {
    final List<DocumentType> superTypes = type.getSuperTypes();
    if (superTypes.isEmpty())
      return canReadTypeAndSubTypes(type);
    // the root super types, each once: a type above this one reached through more than one path is asked once
    return !TypeHierarchy.anySuperType(type, superType -> superType.getSuperTypes().isEmpty() && !canReadTypeAndSubTypes(superType));
  }

  private boolean canReadTypeAndSubTypes(final DocumentType type) {
    if (!canReadType(type))
      return false;
    // each type below once, whatever the number of paths that lead down to it
    return !TypeHierarchy.anySubType(type, subType -> !canReadType(subType));
  }

  /** Whether the user may read the records of the type itself, those of its subtypes not included. */
  private boolean canReadType(final DocumentType type) {
    // every bucket, not one of them (SecurityHelper.canAccessType): a user may be granted some buckets of a type and not others, and
    // the lookup loads a record from whichever bucket holds it
    final List<Integer> bucketIds = type.getBucketIds(false);
    if (bucketIds.isEmpty())
      return SecurityHelper.canAccessType(context.getDatabase(), type, SecurityDatabaseUser.ACCESS.READ_RECORD);
    for (int i = 0; i < bucketIds.size(); i++)
      if (!SecurityHelper.canAccessFile((DatabaseInternal) context.getDatabase(), bucketIds.get(i),
          SecurityDatabaseUser.ACCESS.READ_RECORD))
        return false;
    return true;
  }

  /**
   * Adds to {@code found} every edge between {@code candidate} and {@code anchor} satisfying the
   * pattern direction and properties, read off whichever of the two has the
   * shorter edge list (issue #11699). Adds nothing when no such edge exists.
   *
   * @param unboundIdx position of {@code candidate} in the pattern: 0 means the
   *                   candidate is on the left of the edge, 1 means on the right.
   */
  private void collectEdgesBetweenForMerge(final Vertex candidate, final Vertex anchor, final int unboundIdx,
      final Direction dir, final String relType, final Map<String, Object> relProps, final List<Edge> found) {
    if (dir == Direction.OUT || dir == Direction.BOTH) {
      // Pattern: node0 -OUT-> node1.  Candidate side dictates the lookup direction.
      final Vertex.DIRECTION candDir = unboundIdx == 0 ? Vertex.DIRECTION.OUT : Vertex.DIRECTION.IN;
      final Vertex.DIRECTION otherEnd = unboundIdx == 0 ? Vertex.DIRECTION.IN : Vertex.DIRECTION.OUT;
      collectEdgesTo(candidate, anchor, candDir, otherEnd, relType, relProps, false, found);
    }
    if (dir == Direction.IN || dir == Direction.BOTH) {
      // Pattern: node0 <-IN- node1.  Mirror of the OUT case.
      final Vertex.DIRECTION candDir = unboundIdx == 0 ? Vertex.DIRECTION.IN : Vertex.DIRECTION.OUT;
      final Vertex.DIRECTION otherEnd = unboundIdx == 0 ? Vertex.DIRECTION.OUT : Vertex.DIRECTION.IN;
      // An undirected pattern reads a self-loop in this pass again: a loop is one relationship
      collectEdgesTo(candidate, anchor, candDir, otherEnd, relType, relProps, dir == Direction.BOTH, found);
    }
  }

  /** A relationship whose two ends are the same vertex: an undirected pattern meets it from both sides but it is one relationship. */
  private static boolean isSelfLoop(final Edge edge) {
    return edge.getOut().equals(edge.getIn());
  }

  /**
   * The edges of {@code vertex} in {@code direction}, the incoming side of a unidirectional edge type included, which
   * no vertex stores and the query's lookup answers (issue #8625): a MERGE that did not see it would create the edge
   * again.
   */
  private Iterable<Edge> edgesOf(final Vertex vertex, final Vertex.DIRECTION direction, final String relType) {
    return () -> IncomingEdgeLookup.getEdges(context, vertex, direction, relType);
  }

  /**
   * {@link #edgesOf(Vertex, Vertex.DIRECTION, String)} narrowed to the edges that reach the vertex the row already binds
   * {@code farNode} to, when it binds one: the walk drops every other edge at its bound-node check anyway. Without this a
   * MERGE between a hub and a leaf read the hub's whole edge list, one record load and property check per edge, whichever
   * end the pattern was written from (issue #11699).
   */
  private Iterable<Edge> edgesOf(final Vertex vertex, final Vertex.DIRECTION direction, final String relType,
      final NodePattern farNode, final Result row) {
    final Object far = farNode.getVariable() != null ? row.getProperty(farNode.getVariable()) : null;
    if (far instanceof Vertex farVertex && farVertex.getIdentity() != null && vertex instanceof VertexInternal internal)
      return edgesBetween(internal, direction, farVertex.getIdentity(), relType);
    return edgesOf(vertex, direction, relType);
  }

  /**
   * The edges joining {@code from} to {@code to} in {@code direction}: the engine reads them off whichever end has the
   * shorter edge list (issue #11699). An edge type declared unidirectional stores no incoming side, so its edges are
   * looked for from the end that stores them, or MERGE would not find them and create a second one (issue #8625).
   */
  private Iterable<Edge> edgesBetween(final VertexInternal from, final Vertex.DIRECTION direction, final RID to,
      final String relType) {
    if (IncomingEdgeLookup.isIncomingSideMissing(context.getDatabase().getSchema(), direction, relType))
      return () -> IncomingEdgeLookup.getEdgesConnectedTo(from, direction, to, relType);
    return () -> ((DatabaseInternal) context.getDatabase()).getGraphEngine().getEdgesConnectedTo(from, direction, to, relType);
  }

  /**
   * Adds to {@code found} every relationship joining {@code from} to {@code target} that the pattern's properties accept, as
   * many as there are: parallel relationships are as many matches of the pattern (issue #13137).
   *
   * @param skipSelfLoops the pass of an undirected pattern that reads the edges the first pass read already: a relationship whose two
   *                      ends are the same vertex is one match, not two
   */
  private void collectEdgesTo(final Vertex from, final Vertex target,
      final Vertex.DIRECTION fromDir, final Vertex.DIRECTION otherEnd,
      final String relType, final Map<String, Object> relProps, final boolean skipSelfLoops, final List<Edge> found) {
    final Iterable<Edge> candidates = from instanceof VertexInternal internal && target.getIdentity() != null ?
        edgesBetween(internal, fromDir, target.getIdentity(), relType) :
        from.getEdges(fromDir, relType);
    for (final Edge edge : candidates) {
      matchStep();
      try {
        if (!target.equals(edge.getVertex(otherEnd)))
          continue;
        if (skipSelfLoops && edge.getOut().equals(edge.getIn()))
          continue;
        if (relProps != null && !matchesProperties(edge, relProps))
          continue;
        found.add(edge);
      } catch (final RecordNotFoundException e) {
        // Ghost edge: record was concurrently deleted. Skip and continue.
        GhostEdgeReporter.reportSkipped(e);
      }
    }
  }

  /**
   * Returns the index of the first node in {@code pathPattern} whose variable
   * is already bound to a {@link Vertex} in {@code baseResult}, or -1 if none.
   */
  private int findBoundAnchorIndex(final PathPattern pathPattern, final ResultInternal baseResult) {
    for (int i = 0; i <= pathPattern.getRelationshipCount(); i++) {
      final NodePattern node = pathPattern.getNode(i);
      if (node.getVariable() == null)
        continue;
      final Object bound = baseResult.getProperty(node.getVariable());
      if (bound instanceof Vertex)
        return i;
    }
    return -1;
  }

  /**
   * Refuses a path whose variables an upstream step bound to null (typically an unmatched OPTIONAL MATCH) or, for a node,
   * to a value that is not a node. A variable that is absent is a free one the MERGE binds, and
   * {@link Result#hasProperty(String)} tells the two cases apart.
   *
   * @return per node of the path, the vertex a bare RID it is bound to resolves to, or null when there is nothing to
   * replace (a vertex already, or a free variable); null when no node needs it
   */
  private static Vertex[] checkBoundPathVariables(final PathPattern pathPattern, final Result inputResult) {
    Vertex[] resolved = null;
    for (int i = 0; i <= pathPattern.getRelationshipCount(); i++) {
      final String variable = pathPattern.getNode(i).getVariable();
      final Vertex vertex = WritePatternChecks.boundEndpoint(inputResult, variable);
      if (vertex != null && inputResult.getProperty(variable) != vertex) {
        if (resolved == null)
          resolved = new Vertex[pathPattern.getRelationshipCount() + 1];
        resolved[i] = vertex;
      }
    }
    for (int i = 0; i < pathPattern.getRelationshipCount(); i++)
      WritePatternChecks.checkRelationshipNotNull(inputResult, pathPattern.getRelationship(i).getVariable());
    return resolved;
  }

  /**
   * Walks the path starting from a known anchor at position {@code anchorIdx}.
   * The right side ({@code anchorIdx..lastIdx}) is enumerated first by walking
   * the anchor's outgoing edges (O(degree)); for each right-side completion,
   * the left side ({@code 0..anchorIdx}) is enumerated by walking the anchor's
   * incoming edges of the previous relationship in reverse.
   */
  private void traverseFromAnchor(final PathPattern pathPattern, final int anchorIdx, final Vertex anchorVertex,
      final ResultInternal baseResult, final List<Result> results) {
    final NodePattern anchorPattern = pathPattern.getNode(anchorIdx);
    if (!matchesNodePattern(anchorVertex, anchorPattern, baseResult))
      return;

    final ResultInternal anchored = copyResult(baseResult);
    if (anchorPattern.getVariable() != null)
      anchored.setProperty(anchorPattern.getVariable(), anchorVertex);

    final Object[] anchoredTrace = newPathTrace(pathPattern);
    tracePathElement(anchoredTrace, 2 * anchorIdx, anchorVertex);

    final int lastIdx = pathPattern.getRelationshipCount();

    if (anchorIdx == lastIdx) {
      walkLeft(pathPattern, anchorIdx, anchorVertex, anchored, anchoredTrace, results);
      return;
    }

    // Every right-side completion carries its own bindings, so it carries its own trace too: the left walk
    // that continues it has to extend that one rather than the anchor's.
    final List<TracedResult> rightResults = new ArrayList<>();
    walkRight(pathPattern, anchorIdx, anchorVertex, anchored, anchoredTrace, rightResults);
    for (final TracedResult rr : rightResults)
      walkLeft(pathPattern, anchorIdx, anchorVertex, rr.result(), rr.trace(), results);
  }

  /**
   * A partially-walked path: the row's bindings paired with the path slots {@link #newPathTrace} allocated.
   * <p>
   * Unlike the slot array itself, this wrapper is not gated on the pattern naming a path variable: the list it
   * goes into has one element type, and splitting the walk into traced and untraced variants to save one small
   * record per right-side completion would duplicate the walker. It is the one allocation this carries into a
   * MERGE that binds no path, and only for a pattern whose bound anchor sits in the middle of a longer one.
   */
  private record TracedResult(ResultInternal result, Object[] trace) {
  }

  /**
   * Recursively extends the path forward from {@code nodeIdx} (which is bound
   * to {@code currentVertex}) toward the terminal node, accumulating bindings
   * in {@code rightResults} when {@code nodeIdx} reaches the last node.
   */
  private void walkRight(final PathPattern pathPattern, final int nodeIdx, final Vertex currentVertex,
      final ResultInternal current, final Object[] trace, final List<TracedResult> rightResults) {
    if (nodeIdx == pathPattern.getRelationshipCount()) {
      rightResults.add(new TracedResult(current, trace));
      return;
    }

    final RelationshipPattern relPattern = pathPattern.getRelationship(nodeIdx);
    if (!relPattern.hasTypes())
      return;

    final String relType = relPattern.getFirstType();
    final Map<String, Object> relProps = relPattern.hasProperties()
        ? evaluateMatchProperties(relPattern.getProperties(), current) : null;
    final NodePattern nextPattern = pathPattern.getNode(nodeIdx + 1);
    final Direction dir = relPattern.getDirection();

    if (dir == Direction.OUT || dir == Direction.BOTH)
      walkRightDir(pathPattern, nodeIdx, currentVertex, relPattern, relType, relProps, nextPattern,
          Vertex.DIRECTION.OUT, Vertex.DIRECTION.IN, false, current, trace, rightResults);
    // An undirected pattern reads a self-loop in this pass again: a loop is one relationship, answered once (issue #13117)
    if (dir == Direction.IN || dir == Direction.BOTH)
      walkRightDir(pathPattern, nodeIdx, currentVertex, relPattern, relType, relProps, nextPattern,
          Vertex.DIRECTION.IN, Vertex.DIRECTION.OUT, dir == Direction.BOTH, current, trace, rightResults);
  }

  private void walkRightDir(final PathPattern pathPattern, final int nodeIdx, final Vertex currentVertex,
      final RelationshipPattern relPattern, final String relType, final Map<String, Object> relProps,
      final NodePattern nextPattern, final Vertex.DIRECTION edgeDir, final Vertex.DIRECTION otherEnd,
      final boolean skipSelfLoops, final ResultInternal current, final Object[] trace, final List<TracedResult> rightResults) {
    for (final Edge edge : edgesOf(currentVertex, edgeDir, relType, nextPattern, current)) {
      matchStep();
      if (tookEdge(trace, edge))
        continue;
      if (skipSelfLoops && isSelfLoop(edge))
        continue;
      if (relProps != null && !matchesProperties(edge, relProps))
        continue;
      final Vertex nextV = edge.getVertex(otherEnd);
      if (!matchesNodePattern(nextV, nextPattern, current))
        continue;
      if (nextPattern.getVariable() != null) {
        final Object preBound = current.getProperty(nextPattern.getVariable());
        if (preBound instanceof Vertex pb && !pb.equals(nextV))
          continue;
      }
      final ResultInternal next = copyResult(current);
      if (nextPattern.getVariable() != null)
        next.setProperty(nextPattern.getVariable(), nextV);
      if (relPattern.getVariable() != null)
        next.setProperty(relPattern.getVariable(), edge);
      final Object[] nextTrace = branchPathTrace(trace);
      tracePathElement(nextTrace, 2 * nodeIdx + 1, edge);
      tracePathElement(nextTrace, 2 * nodeIdx + 2, nextV);
      walkRight(pathPattern, nodeIdx + 1, nextV, next, nextTrace, rightResults);
    }
  }

  /**
   * Recursively extends the path backward from {@code nodeIdx} (which is
   * bound to {@code currentVertex}) toward index 0, emitting a final result
   * into {@code results} when index 0 is reached.
   */
  private void walkLeft(final PathPattern pathPattern, final int nodeIdx, final Vertex currentVertex,
      final ResultInternal current, final Object[] trace, final List<Result> results) {
    if (nodeIdx == 0) {
      final ResultInternal r = copyResult(current);
      r.setProperty(WAS_CREATED, false);
      addPathBinding(r, pathPattern, trace);
      results.add(r);
      return;
    }

    final RelationshipPattern relPattern = pathPattern.getRelationship(nodeIdx - 1);
    if (!relPattern.hasTypes())
      return;

    final String relType = relPattern.getFirstType();
    final Map<String, Object> relProps = relPattern.hasProperties()
        ? evaluateMatchProperties(relPattern.getProperties(), current) : null;
    final NodePattern prevPattern = pathPattern.getNode(nodeIdx - 1);
    final Direction dir = relPattern.getDirection();

    // The edge at index (nodeIdx-1) goes prev -[dir]-> current.  Walking
    // backward means following current's edges in the opposite direction:
    // dir == OUT  → current.IN edges,  prev = edge.OUT
    // dir == IN   → current.OUT edges, prev = edge.IN
    // dir == BOTH → walk both
    if (dir == Direction.OUT || dir == Direction.BOTH)
      walkLeftDir(pathPattern, nodeIdx, currentVertex, relPattern, relType, relProps, prevPattern,
          Vertex.DIRECTION.IN, Vertex.DIRECTION.OUT, false, current, trace, results);
    if (dir == Direction.IN || dir == Direction.BOTH)
      walkLeftDir(pathPattern, nodeIdx, currentVertex, relPattern, relType, relProps, prevPattern,
          Vertex.DIRECTION.OUT, Vertex.DIRECTION.IN, dir == Direction.BOTH, current, trace, results);
  }

  private void walkLeftDir(final PathPattern pathPattern, final int nodeIdx, final Vertex currentVertex,
      final RelationshipPattern relPattern, final String relType, final Map<String, Object> relProps,
      final NodePattern prevPattern, final Vertex.DIRECTION edgeDir, final Vertex.DIRECTION otherEnd,
      final boolean skipSelfLoops, final ResultInternal current, final Object[] trace, final List<Result> results) {
    for (final Edge edge : edgesOf(currentVertex, edgeDir, relType, prevPattern, current)) {
      matchStep();
      if (tookEdge(trace, edge))
        continue;
      if (skipSelfLoops && isSelfLoop(edge))
        continue;
      if (relProps != null && !matchesProperties(edge, relProps))
        continue;
      final Vertex prevV = edge.getVertex(otherEnd);
      if (!matchesNodePattern(prevV, prevPattern, current))
        continue;
      if (prevPattern.getVariable() != null) {
        final Object preBound = current.getProperty(prevPattern.getVariable());
        if (preBound instanceof Vertex pb && !pb.equals(prevV))
          continue;
      }
      final ResultInternal next = copyResult(current);
      if (prevPattern.getVariable() != null)
        next.setProperty(prevPattern.getVariable(), prevV);
      if (relPattern.getVariable() != null)
        next.setProperty(relPattern.getVariable(), edge);
      final Object[] nextTrace = branchPathTrace(trace);
      tracePathElement(nextTrace, 2 * nodeIdx - 1, edge);
      tracePathElement(nextTrace, 2 * nodeIdx - 2, prevV);
      walkLeft(pathPattern, nodeIdx - 1, prevV, next, nextTrace, results);
    }
  }

  /**
   * Recursive DFS walker.  {@code nodeIndex} is the current position in the
   * path (0 = start node, {@code pathPattern.getRelationshipCount()} = terminal
   * node).  {@code forcedVertex} is non-null when the node was reached via a
   * preceding edge traversal; otherwise the node is resolved from
   * {@code currentResult} or left as "unbound" for a full-scan.
   *
   * @param trace path slots this call owns outright - every caller either allocates a fresh array or hands over
   *              a {@link #branchPathTrace(Object[])} clone of its own, so this method writes its position into
   *              the array directly and only clones again where it forks into sibling branches
   */
  private void traverseFromNode(final PathPattern pathPattern, final int nodeIndex,
      final Vertex forcedVertex, final ResultInternal currentResult, final Object[] trace, final List<Result> results) {

    final NodePattern nodePattern = pathPattern.getNode(nodeIndex);

    // Determine the vertex at this position
    Vertex vertex = forcedVertex;
    if (nodePattern.getVariable() != null) {
      final Object bound = currentResult.getProperty(nodePattern.getVariable());
      if (bound instanceof Vertex v) {
        if (vertex != null && !vertex.equals(v))
          return;
        // #6461/#6795: vertex == null here means v is the row's own anchor instance (forcedVertex is
        // only ever non-null when this node was just reached via a live edge traversal above, which is
        // already fresh) - reload it before its edges are enumerated below. See reloadAnchorVertex.
        // When forcedVertex IS non-null, keep it: a pre-bound *middle* node reached via traversal must
        // still use the fresh instance, not the possibly-stale one carried from an earlier MATCH.
        vertex = vertex == null ? reloadAnchorVertex(v) : vertex;
      }
    }

    if (nodeIndex == pathPattern.getRelationshipCount()) {
      // Terminal node: the full path has been matched up to here
      if (vertex == null)
        return;

      // If the node variable was pre-bound (from MATCH), the reached vertex must be identical
      if (nodePattern.getVariable() != null) {
        final Object preBound = currentResult.getProperty(nodePattern.getVariable());
        if (preBound instanceof Vertex bv && !bv.equals(vertex))
          return;
      }

      if (!matchesNodePattern(vertex, nodePattern, currentResult))
        return;

      final ResultInternal r = copyResult(currentResult);
      if (nodePattern.getVariable() != null)
        r.setProperty(nodePattern.getVariable(), vertex);
      r.setProperty(WAS_CREATED, false);
      tracePathElement(trace, 2 * nodeIndex, vertex);
      addPathBinding(r, pathPattern, trace);
      results.add(r);
      return;
    }

    final RelationshipPattern relPattern = pathPattern.getRelationship(nodeIndex);

    if (vertex != null) {
      // Anchor is known — verify it matches its own pattern, then traverse edges
      if (!matchesNodePattern(vertex, nodePattern, currentResult))
        return;

      final ResultInternal stepResult = copyResult(currentResult);
      if (nodePattern.getVariable() != null)
        stepResult.setProperty(nodePattern.getVariable(), vertex);

      tracePathElement(trace, 2 * nodeIndex, vertex);

      traverseEdgesFromVertex(pathPattern, nodeIndex, vertex, relPattern, stepResult, trace, results);
    } else {
      // Anchor is unbound — scan all edges of the required type; both endpoints
      // of each edge must satisfy their respective node patterns
      if (!relPattern.hasTypes())
        return;
      final String relType = relPattern.getFirstType();
      if (!context.getDatabase().getSchema().existsType(relType))
        return;

      if (context.getDatabase().getSchema().getType(relType) instanceof EdgeType edgeType && edgeType.isLightweight()) {
        // A lightweight edge has no record to scan, so the type holds nothing to iterate below and the path was never found, then
        // created again by every MERGE (issue #10433). The walk starts from the vertices the first node matches instead, and
        // reads the edges they store, as it does from an anchor the row already binds
        for (final Vertex candidate : findAllNodes(nodePattern, currentResult)) {
          matchStep();
          traverseFromNode(pathPattern, nodeIndex, candidate, currentResult, branchPathTrace(trace), results);
        }
        return;
      }

      final Map<String, Object> relProps = relPattern.hasProperties()
          ? evaluateMatchProperties(relPattern.getProperties(), currentResult) : null;

      @SuppressWarnings("unchecked")
      final Iterator<Identifiable> it = (Iterator<Identifiable>) (Object) context.getDatabase().iterateType(relType, true);
      while (it.hasNext()) {
        matchStep();
        final Identifiable id = it.next();
        if (!(id instanceof Edge edge))
          continue;
        try {
          if (relProps != null && !matchesProperties(edge, relProps))
            continue;

          final Direction dir = relPattern.getDirection();
          final NodePattern nextPattern = pathPattern.getNode(nodeIndex + 1);

          if (dir == Direction.OUT || dir == Direction.BOTH) {
            final Vertex sourceV = edge.getVertex(Vertex.DIRECTION.OUT);
            final Vertex targetV = edge.getVertex(Vertex.DIRECTION.IN);
            if (matchesNodePattern(sourceV, nodePattern, currentResult) && matchesNodePattern(targetV, nextPattern, currentResult)) {
              final ResultInternal stepResult = copyResult(currentResult);
              if (nodePattern.getVariable() != null)
                stepResult.setProperty(nodePattern.getVariable(), sourceV);
              if (relPattern.getVariable() != null)
                stepResult.setProperty(relPattern.getVariable(), edge);
              final Object[] stepTrace = branchPathTrace(trace);
              tracePathElement(stepTrace, 2 * nodeIndex, sourceV);
              tracePathElement(stepTrace, 2 * nodeIndex + 1, edge);
              traverseFromNode(pathPattern, nodeIndex + 1, targetV, stepResult, stepTrace, results);
            }
          }
          if (dir == Direction.IN || (dir == Direction.BOTH && !isSelfLoop(edge))) {
            final Vertex sourceV = edge.getVertex(Vertex.DIRECTION.IN);
            final Vertex targetV = edge.getVertex(Vertex.DIRECTION.OUT);
            if (matchesNodePattern(sourceV, nodePattern, currentResult) && matchesNodePattern(targetV, nextPattern, currentResult)) {
              final ResultInternal stepResult = copyResult(currentResult);
              if (nodePattern.getVariable() != null)
                stepResult.setProperty(nodePattern.getVariable(), sourceV);
              if (relPattern.getVariable() != null)
                stepResult.setProperty(relPattern.getVariable(), edge);
              final Object[] stepTrace = branchPathTrace(trace);
              tracePathElement(stepTrace, 2 * nodeIndex, sourceV);
              tracePathElement(stepTrace, 2 * nodeIndex + 1, edge);
              traverseFromNode(pathPattern, nodeIndex + 1, targetV, stepResult, stepTrace, results);
            }
          }
        } catch (final RecordNotFoundException e) {
          // Ghost edge: record was concurrently deleted. Skip and continue.
          GhostEdgeReporter.reportSkipped(e);
        }
      }
    }
  }

  /**
   * Traverses the edges of {@code vertex} that match {@code relPattern} and
   * recurses into each reachable next node.
   */
  private void traverseEdgesFromVertex(final PathPattern pathPattern, final int nodeIndex,
      final Vertex vertex, final RelationshipPattern relPattern,
      final ResultInternal currentResult, final Object[] trace, final List<Result> results) {

    if (!relPattern.hasTypes())
      return;

    final String relType = relPattern.getFirstType();
    final Map<String, Object> relProps = relPattern.hasProperties()
        ? evaluateMatchProperties(relPattern.getProperties(), currentResult) : null;

    final boolean inbound = relPattern.getDirection() == Direction.IN;
    final Vertex.DIRECTION edgeDir = inbound ? Vertex.DIRECTION.IN : Vertex.DIRECTION.OUT;
    final Vertex.DIRECTION otherEnd = inbound ? Vertex.DIRECTION.OUT : Vertex.DIRECTION.IN;

    final NodePattern nextPattern = pathPattern.getNode(nodeIndex + 1);
    for (final Edge edge : edgesOf(vertex, edgeDir, relType, nextPattern, currentResult)) {
      matchStep();
      if (tookEdge(trace, edge))
        continue;
      try {
        if (relProps != null && !matchesProperties(edge, relProps))
          continue;

        final Vertex nextV = edge.getVertex(otherEnd);
        final ResultInternal stepResult = copyResult(currentResult);
        if (relPattern.getVariable() != null)
          stepResult.setProperty(relPattern.getVariable(), edge);

        final Object[] stepTrace = branchPathTrace(trace);
        tracePathElement(stepTrace, 2 * nodeIndex + 1, edge);

        traverseFromNode(pathPattern, nodeIndex + 1, nextV, stepResult, stepTrace, results);
      } catch (final RecordNotFoundException e) {
        // Ghost edge: segment pointer exists but record was concurrently deleted.
        // Skip and continue - the edge does not satisfy the MERGE pattern.
        GhostEdgeReporter.reportSkipped(e);
      }
    }

    // For undirected patterns also traverse the reverse direction
    if (relPattern.getDirection() == Direction.BOTH) {
      for (final Edge edge : edgesOf(vertex, Vertex.DIRECTION.IN, relType, nextPattern, currentResult)) {
        matchStep();
        if (tookEdge(trace, edge))
          continue;
        try {
          if (isSelfLoop(edge) || (relProps != null && !matchesProperties(edge, relProps)))
            continue;

          final Vertex nextV = edge.getVertex(Vertex.DIRECTION.OUT);
          final ResultInternal stepResult = copyResult(currentResult);
          if (relPattern.getVariable() != null)
            stepResult.setProperty(relPattern.getVariable(), edge);

          final Object[] stepTrace = branchPathTrace(trace);
          tracePathElement(stepTrace, 2 * nodeIndex + 1, edge);

          traverseFromNode(pathPattern, nodeIndex + 1, nextV, stepResult, stepTrace, results);
        } catch (final RecordNotFoundException e) {
          // Ghost edge - same case: segment pointer to a concurrently-deleted edge record. Skip it.
          GhostEdgeReporter.reportSkipped(e);
        }
      }
    }
  }

  /**
   * Creates all nodes and edges in the path that are not already bound from a
   * preceding MATCH.  Never calls {@code findNode()} — every missing node is
   * created fresh.
   *
   * @param answeredBy the index that answered the existence check of the single relationship of the path (issue #12483), whose key
   *                   the commit of the relationship created checks, or null when a walk answered
   */
  private List<Result> createNewPath(final PathPattern pathPattern, final ResultInternal baseResult, final TypeIndex answeredBy) {
    final List<Vertex> vertices = new ArrayList<>();
    // The nodes this MERGE creates. No other transaction can know them, but a relationship from an existing node to one of them
    // can still duplicate a concurrent MERGE's equivalent path from that node (issue #11660)
    final boolean[] createdHere = new boolean[pathPattern.getRelationshipCount() + 1];

    for (int i = 0; i <= pathPattern.getRelationshipCount(); i++) {
      final NodePattern nodePattern = pathPattern.getNode(i);
      Vertex vertex = null;

      if (nodePattern.getVariable() != null) {
        final Object existing = baseResult.getProperty(nodePattern.getVariable());
        if (existing instanceof Vertex v)
          vertex = v;
      }

      if (vertex == null) {
        vertex = createVertex(nodePattern, baseResult, null);
        // The relationships of the path have no endpoint without it: the statement fails, as it does for a refused relationship
        if (vertex.getIdentity() == null)
          throw RecordVetoedException.ofCreate(vertex.getTypeName());
        createdHere[i] = true;
        if (nodePattern.getVariable() != null)
          baseResult.setProperty(nodePattern.getVariable(), vertex);
      }

      vertices.add(vertex);
    }

    final Object[] trace = newPathTrace(pathPattern);
    for (int i = 0; i <= pathPattern.getRelationshipCount(); i++)
      tracePathElement(trace, 2 * i, vertices.get(i));

    // The SET this step absorbed is written with the one relationship of the path (isRelationshipSetFoldable)
    final List<SetClause.SetItem> folded = absorbedSet != null && !relationshipTypeHasDefaults(pathPattern.getRelationship(0))
        ? absorbedSet.getItems() : null;
    for (int i = 0; i < pathPattern.getRelationshipCount(); i++) {
      final RelationshipPattern relPattern = pathPattern.getRelationship(i);
      final Vertex fromVertex = relPattern.getDirection() == Direction.IN
          ? vertices.get(i + 1) : vertices.get(i);
      final Vertex toVertex = relPattern.getDirection() == Direction.IN
          ? vertices.get(i) : vertices.get(i + 1);

      final Edge edge = createEdge(fromVertex, toVertex, relPattern, baseResult, !createdHere[i] && !createdHere[i + 1], answeredBy,
          folded);
      if (createdHere[i] != createdHere[i + 1])
        registerMergedEdgeToCreatedNode(edge, relPattern, createdHere[i + 1] ? vertices.get(i) : vertices.get(i + 1),
            createdHere[i + 1] ? pathPattern.getNode(i + 1) : pathPattern.getNode(i), createdHere[i + 1] ? vertices.get(i + 1) : vertices.get(i),
            createdHere[i + 1]);
      tracePathElement(trace, 2 * i + 1, edge);
      if (relPattern.getVariable() != null)
        baseResult.setProperty(relPattern.getVariable(), edge);
    }

    addPathBinding(baseResult, pathPattern, trace);
    baseResult.setProperty(WAS_CREATED, true);
    if (folded != null)
      baseResult.setProperty(CREATE_SET_FOLDED, true);
    return List.of(baseResult);
  }

  /**
   * Registers with the transaction a relationship this MERGE created between a node that existed and one it created (issue #11660).
   * The existence check that did not find it read the edge list of the existing node, where a concurrent MERGE of the same pattern
   * appends its own path, and two appends commute at commit. The key stands for every such path: the existing node, a placeholder
   * for the created one, the type with its direction from the existing node, and what the relationship and the created node were
   * matched by. So the commit refuses a transaction whose equivalent path another one committed meanwhile, and only that one: a MERGE
   * looking for another far end is another key. It is refused as well when a concurrent MERGE committed a relationship of the type
   * and direction from the same node to a node that existed, which may be one this pattern matches: that key is coarser, so such a
   * commit can cost a retry the pattern did not need, never a duplicate path.
   *
   * @param anchor          the end that existed
   * @param createdPattern  the pattern of the end this MERGE created
   * @param created         that end
   * @param anchorIsLeft    whether the existing end is the left node of the pattern
   */
  private void registerMergedEdgeToCreatedNode(final Edge edge, final RelationshipPattern relPattern, final Vertex anchor,
      final NodePattern createdPattern, final Vertex created, final boolean anchorIsLeft) {
    final TransactionContext tx = ((DatabaseInternal) context.getDatabase()).getTransactionIfExists();
    if (tx == null)
      return;
    // Read back from the records: what was stored is what a later MATCH compares, whatever expressions produced it
    final Map<String, Object> matchedBy = new HashMap<>();
    if (relPattern.hasProperties())
      for (final String key : relPattern.getProperties().keySet())
        matchedBy.put("r." + key, edge.get(key));
    if (createdPattern.hasLabels())
      matchedBy.put("m:", created.getTypeName());
    if (createdPattern.hasProperties())
      for (final String key : createdPattern.getProperties().keySet())
        matchedBy.put("m." + key, created.get(key));
    final String direction = switch (relPattern.getDirection()) {
      case OUT -> anchorIsLeft ? ">" : "<";
      case IN -> anchorIsLeft ? "<" : ">";
      default -> "-";
    };
    tx.addMergedEdge(anchor.getIdentity(), CREATED_END, edge.getTypeName() + direction, matchedBy);
    tx.checkMergedEdge(anchor.getIdentity(), EXISTING_END, edge.getTypeName() + direction);
  }

  /**
   * Returns true if {@code vertex} satisfies {@code nodePattern}'s label and
   * property constraints.
   */
  private boolean matchesNodePattern(final Vertex vertex, final NodePattern nodePattern, final Result result) {
    // Through the one helper, so this reads a disjunction the way every other pattern does (issue #6338). A MERGE
    // pattern cannot actually carry one - the validator refuses a label expression here, as Neo4j does, because the
    // create half of MERGE has no way to act on "A or B" - but the check does not get to be the odd one out.
    if (!Labels.matches(vertex, nodePattern.getLabels(), nodePattern.isLabelDisjunction()))
      return false;
    if (nodePattern.hasProperties()) {
      final Map<String, Object> props = evaluateMatchProperties(nodePattern.getProperties(), result);
      if (!matchesProperties(vertex, props))
        return false;
    }
    return true;
  }

  /**
   * Allocates the slot array a path walk fills in as it binds each element of {@code pathPattern}.
   * <p>
   * Slot {@code 2*i} holds the vertex bound to node {@code i}, slot {@code 2*i+1} the edge bound to
   * relationship {@code i} - a position in the pattern, not a variable name, which is the whole point: a path
   * is made of every node and relationship the pattern names <i>or does not</i>, so it cannot be reconstructed
   * from the row's variable bindings alone (issue #7169).
   */
  private static Object[] newPathTrace(final PathPattern pathPattern) {
    // The walk carries the elements it took when the pattern names a path to rebuild, and when it has several relationships, which
    // must be told apart from the ones already taken (issue #14096). An ordinary single-hop MERGE - the overwhelmingly common one, and
    // a bulk-load hot path - carries a null trace, and every step below is a no-op, so it allocates nothing extra.
    return pathPattern.hasPathVariable() || pathPattern.getRelationshipCount() > 1 ? new Object[2 * pathPattern.getRelationshipCount() + 1]
        : null;
  }

  /**
   * Whether the walk already bound {@code edge} to another relationship of the pattern: a relationship is bound once per pattern, so
   * the pattern is not found through one edge used for two of its relationships, and MERGE creates what is missing (issue #14096).
   * Edges are told apart as {@link LightEdgeRID#isSameEdge} does: parallel lightweight twins are two edges.
   * <p>
   * Relies on the slot layout of {@link #newPathTrace}: the relationships are the odd slots (the nodes are the even ones), and an
   * odd slot not filled yet is null. A change to that layout has to change this scan too.
   */
  private static boolean tookEdge(final Object[] trace, final Edge edge) {
    if (trace == null)
      return false;
    final RID rid = edge.getIdentity();
    if (rid == null)
      return false;
    for (int slot = 1; slot < trace.length; slot += 2)
      if (trace[slot] instanceof Edge taken && taken.getIdentity() != null && LightEdgeRID.isSameEdge(taken.getIdentity(), rid))
        return true;
    return false;
  }

  /** Branches the trace so a sibling walk of the same prefix cannot see this branch's later steps. */
  private static Object[] branchPathTrace(final Object[] trace) {
    return trace == null ? null : trace.clone();
  }

  private static void tracePathElement(final Object[] trace, final int slot, final Object element) {
    if (trace != null)
      trace[slot] = element;
  }

  /**
   * Binds the named path variable to the path the walk actually traversed.
   * <p>
   * The value is a {@link TraversalPath}, the same type MATCH and CREATE bind, so {@code length()},
   * {@code nodes()} and {@code relationships()} answer for a merged path exactly as they do for a matched or
   * created one. This used to be a flat list of just the elements the pattern happened to name, which made an
   * anonymous hop vanish from the path: {@code MERGE p = (a)<-[r]-(b)<-[:T]-(c)} reported {@code length(p) = 1}
   * over three nodes, and {@code MERGE p = (:A)-[:T]->(:B)} - nothing named at all - bound an empty path.
   *
   * @param trace the slot array {@link #newPathTrace(PathPattern)} allocated, filled by the walk
   */
  private void addPathBinding(final ResultInternal result, final PathPattern pathPattern, final Object[] trace) {
    if (!pathPattern.hasPathVariable())
      return;

    // A path variable means newPathTrace allocated the array, and every emit point fills every slot of it
    // before reaching here, so a hole is a bug in the walk rather than a shape a query can produce. Reading
    // past it would bind a truncated path - silently wrong data, which is the exact defect this method exists
    // to fix - so say so instead.
    final TraversalPath path = new TraversalPath(tracedVertex(trace, 0, pathPattern));
    for (int i = 0; i < pathPattern.getRelationshipCount(); i++)
      path.addStep(tracedEdge(trace, 2 * i + 1, pathPattern), tracedVertex(trace, 2 * i + 2, pathPattern));

    result.setProperty(pathPattern.getPathVariable(), path);
  }

  private static Vertex tracedVertex(final Object[] trace, final int slot, final PathPattern pathPattern) {
    final Object element = trace == null ? null : trace[slot];
    if (element instanceof Vertex vertex)
      return vertex;
    throw new IllegalStateException(
        "MERGE: node " + (slot / 2) + " of path '" + pathPattern.getPathVariable() + "' was left unbound: " + element);
  }

  private static Edge tracedEdge(final Object[] trace, final int slot, final PathPattern pathPattern) {
    final Object element = trace == null ? null : trace[slot];
    if (element instanceof Edge edge)
      return edge;
    throw new IllegalStateException(
        "MERGE: relationship " + (slot / 2) + " of path '" + pathPattern.getPathVariable() + "' was left unbound: " + element);
  }

  private ResultInternal copyResult(final Result source) {
    final ResultInternal copy = new ResultInternal();
    for (final String prop : source.getPropertyNames())
      copy.setProperty(prop, source.getProperty(prop));
    return copy;
  }

  /**
   * Tries to find and use an index for the evaluated property constraints.
   * Returns an iterator of matching identifiables, or null if no suitable index found.
   * <p>
   * An index whose every property is bound is looked up by its whole key, the longest such key winning. Otherwise the index of
   * the longest bound leftmost prefix is read as the range of the keys starting with it (issue #11576): {@code MERGE (n:T {a: $x})}
   * over an index on {@code T(a, b)} scanned the whole type for every row. Only an index that walks its keys in order answers a
   * prefix, so a hash index still needs its whole key. Either read is whole and against one committed state, or the caller
   * scans: an entry a read missed would make MERGE create a node that exists.
   */
  private Iterator<Identifiable> tryFindByIndex(final DocumentType type, final String label,
      final Map<String, Object> evaluatedProperties) {
    return tryFindByIndex(type, label, evaluatedProperties, false);
  }

  /**
   * @param wholeKeyOnly only an index whose every property is bound to a non-null value answers, never a prefix (issue #12483)
   */
  private Iterator<Identifiable> tryFindByIndex(final DocumentType type, final String label,
      final Map<String, Object> evaluatedProperties, final boolean wholeKeyOnly) {
    lastLookupIndex = null;
    TypeIndex bestIndex = null;
    int bestMatchCount = 0;
    boolean bestWholeKey = false;
    List<String> bestProperties = null;

    // Polymorphic: an index declared on a supertype is inherited by this type and is just as seekable from it
    // (issue #7021). The cursor it opens is filtered by label below, since it also carries the parent's own
    // records and every sibling child's - and findAllNodes(), unlike the anchor walk, re-verifies only the
    // properties, so a MERGE could otherwise match a record of the wrong type and skip the creation.
    // One being created or dropped by a concurrent DDL is not a candidate (issue #8918): checked per index, allocation-free
    for (final TypeIndex index : type.getAllIndexes(true)) {
      final List<String> indexProperties = index.isReadyForQueries() ? index.getPropertyNamesIfExactKeyLookup() : null;
      if (indexProperties == null)
        continue; // a FULL_TEXT index answers by token, and misses a value with none: MERGE would duplicate it (#8439)
      int matchCount = 0;
      while (matchCount < indexProperties.size() && evaluatedProperties.containsKey(indexProperties.get(matchCount)))
        matchCount++; // leftmost prefix only
      if (matchCount == 0)
        continue;

      final boolean wholeKey = matchCount == indexProperties.size();
      // a whole key beats any prefix, a UNIQUE one included: it is an exact lookup rather than a range
      if ((bestWholeKey || wholeKeyOnly) && !wholeKey)
        continue;
      if (!wholeKey) {
        try {
          // a prefix that misses a record (an unbound column indexed BY ITEM, or a null one skipped) would make MERGE create it
          // again, and one that reaches a record twice would match it twice
          if (!index.supportsOrderedIterations() || !index.prefixReachesEveryRecord(matchCount))
            continue;
        } catch (final IndexException e) {
          continue; // dropped or rebuilt since it was checked: not a candidate, the scan answers
        }
      }
      if (bestIndex == null || (wholeKey && !bestWholeKey) || matchCount > bestMatchCount) {
        bestIndex = index;
        bestMatchCount = matchCount;
        bestWholeKey = wholeKey;
        bestProperties = indexProperties;
      }
    }

    if (bestIndex == null)
      return null;

    // the names read while the index was chosen: read again, a DROP completed since would raise outside the guard below
    final List<String> indexProperties = bestProperties;
    final String[] propertyNames = indexProperties.subList(0, bestMatchCount).toArray(new String[0]);
    final Object[] propertyValues = new Object[propertyNames.length];
    for (int i = 0; i < propertyNames.length; i++) {
      final Object value = evaluatedProperties.get(propertyNames[i]);
      // A temporal wrapper is looked up as the java.time value the index key conversion understands. A declared property
      // holds what a write of the value stores, which is what a MATCH compares it with (InlineProperties.matchesProperty),
      // so that value is the key (issues #9695, #9794)
      final Property property = type.getPolymorphicPropertyIfExists(propertyNames[i]);
      final Object stored = property != null ? InlineProperties.declaredValue(property, context.getDatabase(), value) : null;
      propertyValues[i] = stored != null ? stored : TemporalUtil.toIndexKey(value);
      // a prefix holding a null reaches no record of an index that skips the keys whose every column is null
      if ((!bestWholeKey || wholeKeyOnly) && propertyValues[i] == null)
        return null;
    }

    final Iterator<Identifiable> cursor;
    try {
      // A DOUBLE or a FLOAT is equal to every decimal that narrows to it, and a FLOAT to every double, each under a key of its own: the
      // keys around it are read as a prefix is, and the caller keeps the equal ones. A hash index cannot read them, so the scan answers
      // (issue #15849)
      final boolean looseKey = FloatingKeyBound.hasLooseSlot(bestIndex.getKeyTypes(), propertyValues);
      if (looseKey && !bestIndex.supportsOrderedIterations())
        return null;
      cursor = bestWholeKey && !looseKey ?
          context.getDatabase().lookupByKey(label, propertyNames, propertyValues) :
          ConsistentKeyLookup.prefixForQuery(context.getDatabase(), bestIndex, propertyValues);
    } catch (final IndexException e) {
      // A concurrent DDL is creating, rebuilding or dropping the index: the lookup is read whole or not at all (#9811), and a
      // short one would make MERGE create a node that exists. Nothing was returned yet, so the caller scans the type instead
      return null;
    } catch (final IllegalArgumentException e) {
      // lookupByKey answers "no index" this way, and a lookup under the drop fails with "File with id n was not found"
      if (TypeIndex.isStaleRead(bestIndex, e) || !bestIndex.isReadyForQueries())
        return null;
      throw e;
    }
    usedIndexName = bestIndex.getTypeName() + "[" + String.join(", ", bestWholeKey ? propertyNames :
        indexProperties.toArray(new String[0])) + "]" + (bestWholeKey ? "" : ", prefix: " + String.join(", ", propertyNames));
    lastLookupIndex = bestIndex;
    return Labels.isInheritedIndex(bestIndex, label) ?
        Labels.filterByLabel(cursor, context.getDatabase(), label) :
        cursor;
  }

  /**
   * Finds ALL nodes matching the pattern.
   */
  private List<Vertex> findAllNodes(final NodePattern nodePattern, final Result result) {
    final List<Vertex> matches = new ArrayList<>();
    final Map<String, Object> evaluatedProperties = nodePattern.hasProperties()
        ? evaluateMatchProperties(nodePattern.getProperties(), result)
        : null;

    final List<String> labels = nodePattern.hasLabels() ? nodePattern.getLabels() : null;

    if (labels == null || labels.size() > 1) {
      // No label is every vertex; more than one is a conjunction. The disjunction flag is passed rather than
      // hardcoded, but it can only arrive false here: CypherSemanticValidator.checkNoLabelDisjunction refuses
      // (n:A|B) in MERGE at parse time, because "A or B" says which labels a node MAY have and a write has to
      // know which type to create (issue #6338). Which types can carry every label is decided by Labels, the one
      // place that knows what a label list means, instead of scanning the first label and comparing label lists
      // per record: a type extending a composite carries its labels without listing them as its own supertypes,
      // and MERGE missed such a node and created a duplicate beside the one MATCH found (issue #6352).
      final Iterator<Record> candidates = Labels.iterateMatchingVertices(context.getDatabase(), labels,
          nodePattern.isLabelDisjunction());
      while (candidates.hasNext()) {
        matchStep();
        final Record record = candidates.next();
        if (record instanceof Vertex vertex)
          if (evaluatedProperties == null || matchesProperties(vertex, evaluatedProperties))
            matches.add(vertex);
      }
      return matches;
    }

    final String label = labels.get(0);
    if (!context.getDatabase().getSchema().existsType(label))
      return matches;

    // OPTIMIZATION: try index before full scan
    if (evaluatedProperties != null && !evaluatedProperties.isEmpty()) {
      final DocumentType type = context.getDatabase().getSchema().getType(label);
      if (type != null) {
        final Iterator<Identifiable> indexIter = tryFindByIndex(type, label, evaluatedProperties);
        if (indexIter != null) {
          while (indexIter.hasNext()) {
            matchStep();
            final Identifiable identifiable = indexIter.next();
            if (identifiable == null)
              continue;
            // Index cursors yield RIDs; resolve to record to obtain the Vertex instance
            final Vertex vertex = resolveVertex(identifiable);
            if (vertex != null && matchesProperties(vertex, evaluatedProperties))
              matches.add(vertex);
          }
          return matches;
        }
      }
    }

    @SuppressWarnings("unchecked")
    final Iterator<Identifiable> iterator = (Iterator<Identifiable>) (Object) context.getDatabase().iterateType(label, true);
    while (iterator.hasNext()) {
      matchStep();
      final Identifiable identifiable = iterator.next();
      if (identifiable instanceof Vertex vertex)
        if (evaluatedProperties == null || matchesProperties(vertex, evaluatedProperties))
          matches.add(vertex);
    }
    return matches;
  }

  /**
   * Resolves an {@link Identifiable} (typically an RID returned by an index cursor) to a {@link Vertex} instance.
   * Returns {@code null} if the record cannot be loaded or is not a vertex (e.g. dangling RID after deletion).
   */
  private Vertex resolveVertex(final Identifiable identifiable) {
    if (identifiable instanceof Vertex v)
      return v;
    try {
      final var record = context.getDatabase().lookupByRID(identifiable.getIdentity(), true);
      if (record instanceof Vertex v)
        return v;
    } catch (final Exception ignore) {
      // Record may have been removed or be inaccessible
    }
    return null;
  }

  /**
   * Re-resolves a bound anchor vertex to its latest committed state before its edges are enumerated
   * (issue #6461). {@code executeMerge} wraps each row in its own {@code database.transaction(..., true)}
   * (see that method's Javadoc / issue #6367); when the caller has no outer transaction open, each row's
   * MERGE owns and commits its own transaction. A vertex instance the row carries - bound by an earlier
   * MATCH, or reused across UNWIND rows of the same MERGE - was loaded before its row's transaction
   * started, so once a PRIOR row's MERGE appends the first edge in a direction to it (the one write that
   * rewrites the vertex record's edge-list head pointer) the row's own instance still reflects the
   * pre-append state and a direct {@code vertex.getEdges(...)} on it would miss that edge.
   * <p>
   * The re-read itself lives in {@link CypherVertexReload}, shared with {@code merge.relationship}, which
   * asks the same question of the same rows and had the same hole (issue #7174).
   */
  private Vertex reloadAnchorVertex(final Vertex anchor) {
    return CypherVertexReload.latest(context.getDatabase(), anchor);
  }


  /**
   * Checks if a vertex/edge matches all property filters.
   *
   * @param doc        document to check
   * @param properties expected properties
   * @return true if all properties match
   */
  private boolean matchesProperties(final Document doc, final Map<String, Object> properties) {
    for (final Map.Entry<String, Object> entry : properties.entrySet()) {
      final String key = entry.getKey();
      final Object expectedValue = entry.getValue();

      // MERGE is defined as the MATCH of its pattern: the very comparison a MATCH applies to an inline property, so the
      // two clauses cannot drift apart on a FLOAT, a signed zero or a temporal against stored text (issue #9693), a
      // declared property is found by what the same value was stored as (issues #9695, #9794), and the text a release
      // before the native temporal types stored a temporal as is still that temporal (issues #9636, #9806)
      if (!InlineProperties.matchesProperty(doc, key, expectedValue))
        return false;
    }
    return true;
  }

  /**
   * Creates a vertex from a node pattern.
   *
   * @param nodePattern node pattern to create
   * @param result current result context for evaluating property expressions
   * @param foldedSet the SET items {@link #foldableCreateItems} accepted, applied to the vertex before its first
   *                  save, or null
   * @return created vertex
   */
  private Vertex createVertex(final NodePattern nodePattern, final Result result, final List<SetClause.SetItem> foldedSet) {
    // A pattern element: an existence constraint it does not satisfy yet belongs to the end of the statement, since
    // the SET of a MERGE ... SET upsert is what supplies the property (issue #7945).
    try (final DeferredExistenceChecks.PatternCreate ignored = DeferredExistenceChecks.patternCreate(
        (DatabaseInternal) context.getDatabase())) {
      return createPatternVertex(nodePattern, result, foldedSet);
    }
  }

  /**
   * The {@code SET} items to write together with the node this MERGE creates (issue #8735), or null when the node is
   * saved first and the clauses are applied to the saved record. A node is then written once instead of saved with
   * the pattern's properties and written again by the SET, which grows the record inside its page.
   * <p>
   * The items are the {@code ON CREATE SET} ones followed by those of a {@code SET} this step absorbed, in the
   * order the two clauses would have run. See {@link NewNodeSetFolding} for the shape that can be folded.
   */
  private List<SetClause.SetItem> foldableCreateItems(final NodePattern nodePattern) {
    if (!createItemsResolved) {
      createItemsResolved = true;
      final String variable = nodePattern.getVariable();
      if (variable != null && (absorbedSet != null || isOnCreateSetFoldable(variable))) {
        // absorbSet() accepted the clause only when ON CREATE SET is empty or foldable, so the two are one decision
        final List<SetClause.SetItem> items = new ArrayList<>();
        if (mergeClause.hasOnCreateSet())
          items.addAll(mergeClause.getOnCreateSet().getItems());
        if (absorbedSet != null)
          items.addAll(absorbedSet.getItems());
        if (!items.isEmpty())
          createItems = items;
      }
    }
    return createItems;
  }

  private boolean isOnCreateSetFoldable(final String variable) {
    return mergeClause.hasOnCreateSet()
        && NewNodeSetFolding.isFoldable(mergeClause.getOnCreateSet(), variable::equals, createdVariables(variable), true);
  }

  /**
   * What a single-node MERGE binds when it creates: the node, and the path variable of {@code MERGE p = (n ...)}, which is bound
   * only once the node is created. A folded value reading either would be evaluated before it is bound.
   */
  private List<String> createdVariables(final String variable) {
    final String pathVariable = mergeClause.getPathPattern().getPathVariable();
    return pathVariable != null ? List.of(variable, pathVariable) : List.of(variable);
  }

  /**
   * Takes over the {@code SET} clause that directly follows this MERGE, when it can be written together with a
   * created node (issue #8735) or relationship: a created entity gets it in its first save, and a matched one gets it
   * applied here, as the {@code SET} step would have. A SET that cannot be folded stays a step of its own.
   *
   * @return true when this step now applies the clause, and the caller must not add a step for it
   */
  public boolean absorbSet(final SetClause setClause) {
    if (absorbedSet != null || createItemsResolved)
      return false;
    final PathPattern pathPattern = mergeClause.getPathPattern();
    if (pathPattern.isSingleNode()) {
      final String variable = pathPattern.getFirstNode().getVariable();
      if (variable == null || !NewNodeSetFolding.isFoldable(setClause, variable::equals, createdVariables(variable), true))
        return false;
      // Folded after ON CREATE SET, so that one has to fold as well: a created node takes both in one write or neither
      if (mergeClause.hasOnCreateSet() && !isOnCreateSetFoldable(variable))
        return false;
    } else if (!isRelationshipSetFoldable(pathPattern, setClause))
      return false;
    absorbedSet = setClause;
    // The SET follows the MERGE directly, so the predicates in force at it are the MERGE's own
    absorbedSetApplier = SetClauseApplier.forSetClause(context, evaluator, selection);
    return true;
  }

  /**
   * Whether the SET of a one-relationship MERGE can be written with the relationship the MERGE creates, so that
   * {@code UNWIND $rows AS row MATCH (a {id: row.from}), (b {id: row.to}) MERGE (a)-[r:R {uuid: row.uuid}]->(b) SET r = row}
   * stores each relationship once, instead of creating it with its key and writing it again with the rest of the row (#12640).
   * <p>
   * Besides the shape {@link NewNodeSetFolding} folds, onto the relationship only and reading none of the pattern's variables,
   * it must leave the keys of the pattern as the creation wrote them: the relationship is registered against concurrent MERGE
   * clauses by those keys (issues #11482, #11660), read back from the record, before the SET would have run. A map write keeps
   * them when it writes each one from the variable the pattern took it from ({@code {uuid: row.uuid}} and {@code SET r = row}).
   * An ON CREATE SET runs before the SET and is applied after a path is created, so it keeps the SET a step of its own.
   */
  private boolean isRelationshipSetFoldable(final PathPattern pathPattern, final SetClause setClause) {
    if (pathPattern.getRelationshipCount() != 1 || mergeClause.hasOnCreateSet())
      return false;
    final RelationshipPattern relationship = pathPattern.getRelationship(0);
    final String variable = relationship.getVariable();
    if (variable == null || relationship.getPropertiesParameterName() != null)
      return false;
    final List<String> patternVariables = new ArrayList<>();
    patternVariables.add(variable);
    for (final NodePattern node : pathPattern.getNodes())
      if (node.getVariable() != null)
        patternVariables.add(node.getVariable());
    if (pathPattern.getPathVariable() != null)
      patternVariables.add(pathPattern.getPathVariable());
    if (!NewNodeSetFolding.isFoldable(setClause, variable::equals, patternVariables, false))
      return false;

    final Map<String, Object> keys = relationship.hasProperties() ? relationship.getProperties() : Map.of();
    for (final SetClause.SetItem item : setClause.getItems()) {
      switch (item.getType()) {
      case PROPERTY -> {
        if (keys.containsKey(item.getProperty()))
          return false;
      }
      case MERGE_MAP, REPLACE_MAP -> {
        if (keys.isEmpty())
          continue;
        if (item.getValueExpression() instanceof MapExpression map) {
          // a literal: += keeps the keys it does not name, = removes every key
          if (item.getType() == SetClause.SetType.REPLACE_MAP)
            return false;
          for (final String key : map.getEntries().keySet())
            if (keys.containsKey(key))
              return false;
        } else if (item.getValueExpression() instanceof VariableExpression map) {
          for (final Map.Entry<String, Object> key : keys.entrySet())
            if (!(key.getValue() instanceof PropertyAccessExpression access) || !key.getKey().equals(access.getPropertyName())
                || !map.getVariableName().equals(access.getVariableName()))
              return false;
        } else
          return false;
      }
      default -> {
        return false;
      }
      }
    }
    return true;
  }

  /**
   * Whether the type the relationship is created with fills a default value in a property the record is created without. A
   * folded SET would then write its map before the default is filled in, and keep a default the SET step removes: the
   * relationship is created with its pattern's properties and the SET is applied to it, as the SET step would.
   */
  private boolean relationshipTypeHasDefaults(final RelationshipPattern relPattern) {
    final String type = relPattern.hasTypes() ? relPattern.getFirstType() : "EDGE";
    final Schema schema = context.getDatabase().getSchema();
    return schema.existsType(type) && NewNodeSetFolding.fillsDefaults(schema.getType(type));
  }

  private CreatedReadonlyRecords createdRecords() {
    if (createdRecords == null)
      createdRecords = CreatedReadonlyRecords.of(context);
    return createdRecords;
  }

  private Vertex createPatternVertex(final NodePattern nodePattern, final Result result,
      final List<SetClause.SetItem> foldedSet) {
    // No label written: land in the reserved sentinel directly, bypassing ensureCompositeType - see
    // CreateStep.createVertex for why (issue #6395 review).
    String typeName;
    if (nodePattern.hasLabels()) {
      // Introduced labels, validated here - see CreateStep.createVertex (issue #8100).
      Labels.requireUsableLabelNames(nodePattern.getLabels(), "a label in MERGE");
      typeName = Labels.ensureCompositeType(context.getDatabase().getSchema(), nodePattern.getLabels());
    } else {
      typeName = Labels.NO_LABEL_TYPE;
      context.getDatabase().getSchema().getOrCreateVertexType(Labels.NO_LABEL_TYPE);
    }
    // The labels the folded SET adds are part of the type the node is created with (issue #13481), unless one brings a property
    // definition: the SET is then applied to the saved node, as without folding
    int labelsAddedBySet = 0;
    List<SetClause.SetItem> foldedItems = foldedSet;
    if (foldedSet != null) {
      final NewNodeSetFolding.FoldedType folded = NewNodeSetFolding.withLabels(context.getDatabase().getSchema(), typeName, foldedSet);
      if (folded == null)
        foldedItems = null;
      else {
        typeName = folded.typeName();
        labelsAddedBySet = folded.labelsAdded();
      }
    }
    lastCreateFolded = foldedItems != null;

    final MutableVertex vertex = context.getDatabase().newVertex(typeName);

    if (nodePattern.hasProperties()) {
      final Map<String, Object> evaluatedProperties = evaluateProperties(nodePattern.getProperties(), result);
      setProperties(vertex, evaluatedProperties, nodePattern.getProperties());
    }

    final int patternProperties = vertex.getPropertyNames().size();
    final int assignedBySet;
    if (foldedItems != null)
      assignedBySet = NewNodeSetFolding.applyAndSave(foldedItems, vertex, result, evaluator, context);
    else {
      assignedBySet = 0;
      vertex.save();
    }
    // A before-create listener refused the node (issue #14698): nothing was created, so nothing is counted, and the caller tells it
    // by its missing identity
    if (vertex.getIdentity() == null)
      return vertex;
    createdRecords().register(vertex);

    final QueryStatistics stats = context.getStatistics();
    stats.incNodesCreated();
    if (nodePattern.hasLabels())
      // ArcadeDB dedups labels (Labels.ensureCompositeType), so count distinct labels only,
      // matching the actual number of labels added to the vertex.
      stats.addLabelsAdded((int) nodePattern.getLabels().stream().distinct().count());
    if (labelsAddedBySet > 0)
      stats.addLabelsAdded(labelsAddedBySet);
    stats.addPropertiesSet(patternProperties + assignedBySet);

    return vertex;
  }

  /**
   * Creates an edge between two vertices.
   *
   * @param fromVertex source vertex
   * @param toVertex target vertex
   * @param relPattern relationship pattern
   * @param result current result context for evaluating property expressions
   * @return created edge
   */
  /**
   * @param betweenExistingNodes both endpoints existed before this MERGE: a concurrent MERGE may be creating the same relationship,
   *                             which the commit then refuses (issue #11482)
   * @param foldedSet            the SET items {@link #isRelationshipSetFoldable} accepted, written with the relationship, or null
   */
  private Edge createEdge(final Vertex fromVertex, final Vertex toVertex, final RelationshipPattern relPattern,
                          final Result result, final boolean betweenExistingNodes, final TypeIndex answeredBy,
                          final List<SetClause.SetItem> foldedSet) {
    try (final DeferredExistenceChecks.PatternCreate ignored = DeferredExistenceChecks.patternCreate(
        (DatabaseInternal) context.getDatabase())) {
      return createPatternEdge(fromVertex, toVertex, relPattern, result, betweenExistingNodes, answeredBy, foldedSet);
    }
  }

  private Edge createPatternEdge(final Vertex fromVertex, final Vertex toVertex, final RelationshipPattern relPattern,
                          final Result result, final boolean betweenExistingNodes, final TypeIndex answeredBy,
                          final List<SetClause.SetItem> foldedSet) {
    final String type = relPattern.hasTypes() ? relPattern.getFirstType() : "EDGE";

    // Ensure edge type exists (Cypher auto-creates types)
    if (!context.getDatabase().getSchema().existsType(type)) {
      Labels.requireUsableRelationshipTypeName(type);
      context.getDatabase().getSchema().getOrCreateEdgeType(type);
    }

    // Evaluate edge properties BEFORE creating the edge so they are passed to newEdge() and set
    // before the internal save()/validation. Otherwise edges with mandatory properties fail
    // validation inside newEdge() (issue #4413).
    Map<String, Object> evaluatedProperties = null;
    final Edge edge;
    int propertiesSet = -1;
    if (foldedSet == null) {
      final Object[] edgeProperties;
      if (relPattern.hasProperties()) {
        final Map<String, Object> rawProperties = relPattern.getProperties();
        evaluatedProperties = evaluateProperties(rawProperties, result);
        final List<Object> keyValues = new ArrayList<>(evaluatedProperties.size() * 2);
        for (final Map.Entry<String, Object> entry : evaluatedProperties.entrySet()) {
          // Skip a null value, matching setProperties (the vertex creation branch) and CreateStep's own
          // buildEdgeProperties/buildPropertiesFromParameter: Cypher property maps don't remove via null the way
          // SET's merge form does, so a null entry is simply not stored (issue #7629).
          final Object value = entry.getValue();
          if (value != null) {
            keyValues.add(entry.getKey());
            keyValues.add(CypherValues.coerceAndValidatePropertyValue(value, entry.getKey(),
                originOf(rawProperties, entry.getKey(), value)));
          }
        }
        edgeProperties = keyValues.toArray();
      } else
        edgeProperties = null;

      edge = edgeProperties != null
          ? fromVertex.newEdge(type, toVertex, edgeProperties)
          : fromVertex.newEdge(type, toVertex);
    } else {
      // The SET this step absorbed is applied to the properties the relationship is created with (issue #12640)
      final Map<String, Object> properties = new LinkedHashMap<>();
      if (relPattern.hasProperties()) {
        final Map<String, Object> rawProperties = relPattern.getProperties();
        evaluatedProperties = evaluateProperties(rawProperties, result);
        for (final Map.Entry<String, Object> entry : evaluatedProperties.entrySet()) {
          // Skip a null value, as the branch above does (issue #7629)
          final Object value = entry.getValue();
          if (value != null)
            properties.put(entry.getKey(), CypherValues.coerceAndValidatePropertyValue(value, entry.getKey(),
                originOf(rawProperties, entry.getKey(), value)));
        }
      }
      final int patternProperties = properties.size();
      propertiesSet = patternProperties + NewNodeSetFolding.apply(foldedSet, context.getDatabase().getSchema().getType(type), properties, result,
          evaluator, context);

      final Object[] keyValues = new Object[properties.size() * 2];
      int i = 0;
      for (final Map.Entry<String, Object> entry : properties.entrySet()) {
        keyValues[i++] = entry.getKey();
        keyValues[i++] = entry.getValue();
      }
      edge = fromVertex.newEdge(type, toVertex, keyValues);
    }

    createdRecords().register(edge);

    if (betweenExistingNodes) {
      // The match that did not find it read an edge list a concurrent MERGE may be appending the same relationship to (#11482)
      final TransactionContext tx = ((DatabaseInternal) context.getDatabase()).getTransactionIfExists();
      if (tx != null) {
        // Also marks the keys a MERGE from either end that creates its far node checks (#11660)
        tx.addMergedEdgeBetweenExistingNodes(fromVertex.getIdentity(), toVertex.getIdentity(), edge.getTypeName(), evaluatedProperties);
        if (answeredBy != null)
          // No edge list was read, so no head read refuses the commit when a concurrent transaction creates this relationship by any
          // other statement: the key of the index it looked it up by does, which the commit of every relationship of the type marks
          tx.checkMergedEdgeByIndex(fromVertex.getIdentity(), toVertex.getIdentity(), answeredBy, edge);
      }
    }

    final QueryStatistics stats = context.getStatistics();
    stats.incRelationshipsCreated();
    stats.addPropertiesSet(propertiesSet >= 0 ? propertiesSet : edge.getPropertyNames().size());

    return edge;
  }

  /**
   * Sets properties on a document from a property map. Rejects a map property value - {@code MERGE (n {m: $m})}
   * with {@code $m} a map - exactly like {@link SetClauseApplier} already does for the {@code ON CREATE}/
   * {@code ON MATCH SET} actions, instead of silently storing it only on the creation branch (issue #7629).
   * A null value is skipped, matching {@link CreateStep#setProperties}: Cypher property maps don't remove via
   * null the way SET's merge form does, so a null entry is simply not stored.
   *
   * @param rawProperties the pattern's own property map, still holding what the query wrote before
   *                      {@link #evaluateProperties} replaced each entry with its value, so a refusal can name
   *                      where the value came from the way CREATE and SET already do (issue #7729)
   */
  private void setProperties(final MutableDocument document, final Map<String, Object> properties,
      final Map<String, Object> rawProperties) {
    for (final Map.Entry<String, Object> entry : properties.entrySet()) {
      final Object value = entry.getValue();
      if (value != null)
        document.set(entry.getKey(), CypherValues.coerceAndValidatePropertyValue(value, entry.getKey(),
            originOf(rawProperties, entry.getKey(), value)));
    }
  }

  /**
   * The origin of one property, read back out of the pattern's raw property map: the parameter's name for a bare
   * parameter, the expression itself for a computed value, and null for a literal, which a message has nothing to
   * say about that it does not already show. {@link #evaluateProperties} returns only the evaluated values, so
   * without this a map refused by MERGE named the property and nothing else, while the same refusal from CREATE or
   * SET named where the value came from (issue #7729).
   * <p>
   * Reading the raw map back here is safe because {@link #evaluateProperties} builds and returns a new map and
   * never writes to the one it is given - it could not, since a pattern is re-evaluated per matched row and an
   * in-place replacement of an {@code Expression} by its first row's value would break every row after it.
   * <p>
   * Only a map, or a list that might contain one, can ever be refused, so only those pay the lookup - a scalar
   * property, which is nearly every property ever written, is answered by two {@code instanceof} tests against a
   * reference already in hand. That is what keeps this off the MERGE write path's cost: deferring the lookup to
   * the failure path itself would need either a supplier allocated per call or a second map built per row, and
   * both cost more on the path that succeeds than this does.
   */
  private static Object originOf(final Map<String, Object> rawProperties, final String property, final Object value) {
    if (rawProperties == null || !(value instanceof Map || value instanceof List))
      return null;
    final Object raw = rawProperties.get(property);
    if (raw instanceof CypherASTBuilder.ParameterReference parameter)
      return parameter.getName();
    return raw instanceof Expression ? raw : null;
  }

  /**
   * Evaluates property expressions against the current result context.
   * This handles cases like: {subtype: BatchEntry.subtype, name: BatchEntry.name}
   * where the property values are expressions that need to be evaluated.
   *
   * @param properties raw property map from the pattern
   * @param result current result context containing variables
   * @return evaluated property map with actual values
   */
  private Map<String, Object> evaluateProperties(final Map<String, Object> properties, final Result result) {
    return evaluateProperties(properties, result, false);
  }

  /**
   * Evaluates the inline properties of a pattern the MERGE is MATCHING with. A Cypher temporal wrapper is kept as it
   * is instead of being turned into its storage form, so a zoned {@code datetime()} is compared by instant like the
   * identical {@code MATCH} does ({@link InlineProperties#matchesResolvedValue}) rather than as text, which no stored
   * DATETIME ever equals (issue #9334). The creation path keeps {@link #evaluateProperties(Map, Result)}: what is
   * written is the storage form.
   */
  private Map<String, Object> evaluateMatchProperties(final Map<String, Object> properties, final Result result) {
    return evaluateProperties(properties, result, true);
  }

  private static Object storageOrWrapper(final Object value, final boolean keepWrapper) {
    if (!keepWrapper)
      return TemporalUtil.toCoreJavaType(value);
    if (value instanceof CypherTemporalValue)
      return value;
    // A native java.time parameter (a datetime sent over Bolt or HTTP) is wrapped like datetime() so both compare alike
    if (TemporalUtil.isNativeTemporal(value)) {
      final Object wrapped = TemporalUtil.fromCoreJavaType(value);
      if (wrapped instanceof CypherTemporalValue)
        return wrapped;
    }
    return TemporalUtil.toCoreJavaType(value);
  }

  /**
   * Every inline property of the MERGE pattern, node or relationship, is evaluated through here before anything is matched
   * or created with it, so a null that arrives at run time is refused here, as the validator refuses a literal one (#10191).
   * <p>
   * A value that is neither an {@link Expression} nor a {@link CypherASTBuilder.ParameterReference} is a literal the parser kept as
   * its Java value, and stays what it is: a string is never read as the name of a variable or as {@code variable.property}
   * (issue #13133).
   */
  private Map<String, Object> evaluateProperties(final Map<String, Object> properties, final Result result,
      final boolean keepTemporalWrapper) {
    final Map<String, Object> evaluated = new HashMap<>();

    for (final Map.Entry<String, Object> entry : properties.entrySet()) {
      final String key = entry.getKey();
      Object value = entry.getValue();

      // If the value is an Expression object, evaluate it in the current result context
      if (value instanceof Expression) {
        value = storageOrWrapper(evaluator.evaluate((Expression) value, result, context), keepTemporalWrapper);
      }
      // Resolve parameter references (e.g., $username -> actual value from context)
      else if (value instanceof CypherASTBuilder.ParameterReference) {
        final String paramName = ((CypherASTBuilder.ParameterReference) value).getName();
        if (context.getInputParameters() != null)
          value = storageOrWrapper(context.getInputParameters().get(paramName), keepTemporalWrapper);
      }

      WritePatternChecks.checkMergePropertyValue(key, value);
      evaluated.put(key, value);
    }

    return evaluated;
  }

  /**
   * Applies a SET clause to the result (used for ON CREATE SET / ON MATCH SET).
   * <p>
   * The clause is served by the same {@link SetClauseApplier} the stand-alone SET step uses, so every shape the
   * shared parser production emits - the dynamic-key form, the expression-target forms, the property-value type
   * check and the simultaneous-assignment rule - behaves here exactly as it does outside a MERGE (issue #6831).
   * The applier is configured for a merge action, which is what keeps an unchanged value from being re-written
   * (issue #4474).
   *
   * @param setClause          the SET clause to apply
   * @param result             the result containing variables to update
   * @param labelReplacements  the vertices a label write earlier in this step replaced, and the machinery to
   *                           perform the next one
   */
  private void applySetClause(final SetClause setClause, final Result result,
      final LabelReplacements labelReplacements) {
    if (setClause == null || setClause.isEmpty())
      return;
    // A fresh map per call, so read-your-writes reaches across the items of this clause and no further. That is the
    // pre-existing behaviour - the MERGE copy had no such cache at all - and it is narrower than the transaction:
    // a path pattern matching several existing rows fans out inside ONE executeMerge(), and those rows do not see
    // each other's writes. They target different records, which is why it has never mattered.
    setApplier.apply(setClause, result, new HashMap<>(), labelReplacements);
  }

  /**
   * Applies repeated ON CREATE / ON MATCH SET clauses in source order (issue #11691). Each is a SET of its own, so its
   * values are evaluated after the previous one was applied; the shared map carries the read-your-writes reach across
   * them, as it would across consecutive SET clauses.
   */
  private void applySetClauses(final List<SetClause> setClauses, final Result result, final LabelReplacements labelReplacements) {
    if (setClauses.size() == 1) {
      applySetClause(setClauses.getFirst(), result, labelReplacements);
      return;
    }
    final Map<RID, MutableDocument> written = new HashMap<>();
    for (final SetClause setClause : setClauses)
      if (!setClause.isEmpty())
        setApplier.apply(setClause, result, written, labelReplacements);
  }

  /** Called when this step ends the statement: nothing reads its rows, so it does not hold them until every row has written. */
  public void streamRows() {
    streamsRows = true;
  }

  /**
   * Called when no clause after this one reads what it writes but one of them writes too: the rows are handed out one at a time
   * as they are written, so the write of a row and the writes the clauses after it make for that row run before the next row,
   * in the order of the rows, as in Neo4j (issue #13120).
   */
  public void streamRowsOneAtATime() {
    streamsRows = true;
    oneRowAtATime = true;
  }

  private void releaseHeap() {
    if (heapLimit != null) {
      heapLimit.release();
      heapLimit = null;
    }
  }

  @Override
  public void close() {
    releaseHeap();
    super.close();
  }

  /**
   * Evaluates a simple expression for SET clauses.
   * Currently supports:
   * - String literals: 'Alice', "Bob"
   * - Numbers: 42, 3.14
   * - Booleans: true, false
   * - null
   * - Variable references
   * - Property access: variable.property
   */
  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    final String ind = getIndent(depth, indent);
    builder.append(ind);
    builder.append("+ MERGE");
    if (usedIndexName != null)
      builder.append(" [index: ").append(usedIndexName).append("]");
    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");
    }
    return builder.toString();
  }

  private static String getIndent(final int depth, final int indent) {
    return "  ".repeat(Math.max(0, depth * indent));
  }
}
