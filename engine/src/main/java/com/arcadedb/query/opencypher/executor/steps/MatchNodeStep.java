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
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.function.graph.IdFunction;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.ConsistentKeyLookup;
import com.arcadedb.index.FloatingKeyBound;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.executor.DistinctKeySeek;
import com.arcadedb.query.opencypher.executor.PartitionPruning;
import com.arcadedb.query.opencypher.executor.RidTextKeys;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.InExpression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.ParameterExpression;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.StringMatchExpression;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.ast.WhereClause;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.executor.IdSeekValues;
import com.arcadedb.query.opencypher.executor.operators.InListValues;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.RowIndependentValues;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexRangeScan;
import com.arcadedb.query.opencypher.parser.CypherASTBuilder;
import com.arcadedb.query.opencypher.query.WithoutKeyIndexes;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ExecutionStepInternal;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.PhysicalOrderRidFetcher;
import com.arcadedb.query.sql.executor.QueryHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.SelectExecutionPlanner;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.utility.ScanPressureReporter;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Execution step for matching node patterns.
 * Fetches vertices from the database by type (label).
 * <p>
 * Example: MATCH (n:Person)
 * - Iterates all vertices of type "Person"
 * - Binds each vertex to variable 'n'
 * <p>
 * Supports optional inline WHERE filter (predicate pushdown) to evaluate
 * predicates during scanning rather than in a separate FilterPropertiesStep.
 */
public class MatchNodeStep extends AbstractExecutionStep {
  private final String              variable;
  private final NodePattern         pattern;
  // Optional ids the WHERE clause pins the node to (elementId(n) = $id, id(n) IN $ids, ...), fetched by RID: issue #12134
  private final InListValues        idSeek;
  private final BooleanExpression   whereFilter; // Optional inline WHERE predicate (pushdown)
  private final ExpressionEvaluator evaluator;   // Shared evaluator for WHERE/ID expression resolution
  // Read-only empty result used to evaluate context-only pattern property expressions (e.g. a parameter
  // map field like $edge_data.uuid) when the pattern has no input row. Row-variable lookups against it
  // return null gracefully. Shared static because it is only ever read; the immutable backing map makes
  // any accidental write fail fast (UnsupportedOperationException) instead of racing shared state across
  // concurrent queries (issue #4909).
  private static final Result       EMPTY_RESULT = new ResultInternal(Collections.emptyMap());
  private final Expression          dynamicIdExpression; // Pre-analyzed expression for runtime RID resolution (issue #3864)
  // Whether that expression reads only what the input row binds, not the variable this step binds (WHERE id(a) = id(a) reads a, which
  // the row does not hold: a null there is no answer for the row)
  private final boolean             dynamicIdReadsOnlyTheRow;
  // The IN-lists of the WHERE filter a property index can answer, found once here rather than per input row (see InListSeek)
  private final List<InListSeek>    inListSeeks;
  // The range and STARTS WITH predicates of the WHERE filter an ordered index can answer, found once too (see RangeBound)
  private final List<RangeBound>    rangeBounds;
  // The large range the step is reading in physical order, closed with the step: a LIMIT stops reading it before its last record
  private       PhysicalOrderRidFetcher openRangeFetcher;
  // The range seek gave way to the walk of the label for good: its range is the same for every row and holds too much of the
  // label, or ranges only the row can tell did so, or left the row to the walk, MAX_ROW_RANGE_SEEKS_GIVEN_WAY rows in a row (see
  // #tryRangeIndexSeek). Read-only statements only: it is what turns the walk back into a cached one once the seek has proved to
  // serve none of the rows
  private       boolean             rangeSeekDeclined;
  private       int                 rangeSeeksGivenWay;
  /** Consecutive rows whose own bounds the range seek may leave to the walk of the label before it stops trying for the statement. */
  private static final int          MAX_ROW_RANGE_SEEKS_GIVEN_WAY = 8;
  // Display-only diagnostic fields surfaced through {@link #prettyPrint}. Mirrors the
  // {@code usedIndexName} pattern: written once during the first iterator setup and read by the
  // pretty printer at plan-print time. Not safe to share a step instance across concurrent MATCH
  // branches - if a future change drives parallel sub-plans through the same step, all three fields
  // (including cachedFullScanCandidates below, and the per-execution range seek state above: openRangeFetcher, rangeSeekDeclined
  // and rangeSeeksGivenWay) need to move to a per-execution scope or be guarded.
  private       String              usedIndexName; // Track which index was used (if any)
  private final Set<String>         usedIndexNames = new LinkedHashSet<>(); // the indexes sought by the plan of a node with no single type, once each
  // TRUE WHEN THE CANDIDATES OF THE LAST COMPUTED ITERATOR DEPEND ON THE INPUT ROW: a node pattern that names no single
  // type (no label, or several) pinned by a value, or a list of values, the row decides is answered by index seeks that are made
  // again for every row, so its candidates are not the same for every row and must not be cached (issues #12522, #12546)
  private       boolean             candidatesDependOnTheRow = false;
  // The label whose vertices the user was found allowed to read, so that a chained MATCH, which re-opens the scan per outer row,
  // asks the permission of a static label once (issue #12663)
  private       String              readableLabel;
  // The full type scan the step reads from, kept only to report in a profile whether the heap budget reduced its read-ahead (#9404)
  // READ BY THE PROFILE WHILE THE THREAD THAT RUNS THE STEP WRITES THEM
  private volatile ScanPressureReporter scanIterator;
  private final    AtomicLong           completedScansShrunkBatches = new AtomicLong();
  // THE FULL TYPE SCAN IN PROGRESS, KEPT TO GIVE ITS READ-AHEAD BACK WHEN THE STEP CLOSES OR OPENS ANOTHER SCAN
  private volatile ScanPressureReporter openScan;
  // The IN-list seek the step is reading, closed with the step: a LIMIT stops reading it before its last key
  private DistinctKeySeek openSeek;
  private       String              usedPartitionBucket; // Track partition bucket pruning (if any) - same write-once-per-execution contract as usedIndexName
  // Full snapshot of a row-independent full-type-scan's candidates, populated (via recordingIterator) only
  // once the first getVertexIterator() call of a CHAINED match (prev != null) has been fully drained by the
  // caller, and replayed from then on for every later re-open instead of re-opening a live
  // database.iterateType() cursor per outer input row (a chained MATCH, e.g. MATCH (), p0 = (), re-opens
  // that scan once per outer input row). Without this, a vertex a downstream MERGE/CREATE creates
  // mid-query - whether of a brand-new type or of a type that already existed - is visible to a later
  // re-open and retroactively grows this MATCH's cardinality after earlier rows already reached WHERE/MERGE
  // (issue #6602). Only enabled for a pattern this class can prove is 100% independent of the current input
  // row: no ID filter (static or dynamic), no dynamic labels, and (for a single-label pattern) no properties
  // or a WHERE-driven equality predicate on this pattern's own variable that could route to a row-dependent
  // index/partition lookup - see {@link #isRowIndependentFullScan()}. Scoped to prev != null: a standalone
  // MATCH calls getVertexIterator() exactly once regardless, so caching there would only add eager
  // materialization cost (and memory) for large scans with no correctness benefit.
  // <p>
  // Performance: staying null until the first pass is fully drained (rather than eagerly draining on the
  // first call) matters beyond just deferring the cost - it preserves LIMIT push-down/early-termination for
  // the common case where the outer input produces exactly one row (this scan is opened once, satisfies a
  // LIMIT after a few elements, and is never re-opened): the bug this field guards against can only occur
  // from a SECOND re-open onward, so a query shape that never re-opens this scan pays none of the eager-scan
  // cost, exactly like the pre-fix behaviour. See {@link #recordingIterator}.
  // <p>
  // Memory/CPU tradeoff once a genuine second re-open DOES happen: for a chained label-less or multi-label
  // pattern over a very large vertex type, this then holds every candidate's Identifiable in memory for the
  // rest of the step's lifetime instead of streaming a live cursor per re-open. That is a clear win when the
  // pattern is re-opened many times (turns O(N) per outer row into one O(N) resolve), but it does mean the
  // full candidate set is resident rather than GC-able as it streams past - deliberate, since re-opening a
  // live cursor per row is exactly the mechanism issue #6602 exploits, and the RID list is far lighter than
  // the vertices it names.
  private       List<Identifiable>  cachedFullScanCandidates;
  // What the batches of the CALL { } IN TRANSACTIONS steps before this one committed since the snapshot above was taken or last
  // brought up to date: the rows of a batch reach this step once the batch committed, and must see what it committed (issue
  // #14803). Null when no such step comes before this one, which is every statement without IN TRANSACTIONS
  private       SubqueryStep.CommittedBatches committedBatchesBefore;
  // The type whose polymorphic index set is held below, compared by identity so a re-resolved type (a
  // schema change mid-query) resolves afresh rather than answering from the old one's indexes.
  private       DocumentType        indexesResolvedForType;
  // Resolved once per type rather than per input row: unlike a type's own index collection, which is a
  // view over a map it already keeps, the polymorphic one is BUILT - a HashSet plus a walk of every
  // supertype - so a chained MATCH that re-opens this scan per outer row was allocating one per row from
  // the moment issue #7021 made this lookup polymorphic. Same write-once-per-execution contract as the
  // fields above, and cleared with them.
  private       List<TypeIndex>     polymorphicIndexes;
  /** Context variable the plan sets to TRUE for a read-only statement; the scan hash below is only ever built for one. */
  public static final String READ_ONLY_STATEMENT_KEY = "cypherReadOnlyStatement";
  /**
   * Upper bound on the records a transient scan hash may hold, so it cannot outweigh the scans it replaces. Each
   * concurrent query, and each unindexed chained MATCH step in it, holds its own hash (tens of MB at the cap).
   */
  private static final long  SCAN_HASH_MAX_RECORDS   = 200_000L;

  // Issue #8695: a chained single-label MATCH whose inline equality has no index re-scans the whole type once per outer
  // row. From the second such scan on, the type is read once into a hash over one property (see
  // {@link ScanPropertyHashIndex}) and each row only visits the records sharing its value. Per-execution state like
  // the fields above, never reset because the step instance lives for one execution. {@code unindexedScanOpens} counts
  // the scans so a query that opens it once (a LIMIT, a single outer row) never pays for the build. Only for a
  // read-only statement: the snapshot would not see a record an upstream CREATE/SET/MERGE produced mid-query, which
  // the live scan does. Under READ_COMMITTED it likewise does not see records other transactions commit after the
  // build; accepted, since the statement is a point-in-time read anyway. A dynamic-label pattern never uses it: the
  // hash is built for one label.
  private       int                   unindexedScanOpens;
  private       String                scanHashProperty;
  private       ScanPropertyHashIndex scanHashIndex;
  private       boolean               scanHashDeclined;
  private       int                   scanHashMisses;

  /**
   * Creates a match node step.
   *
   * @param variable variable name to bind vertices to
   * @param pattern  node pattern to match
   * @param context  command context
   */
  public MatchNodeStep(final String variable, final NodePattern pattern, final CommandContext context) {
    this(variable, pattern, context, null, null);
  }

  /**
   * Creates a match node step with ID filter optimization.
   *
   * @param variable variable name to bind vertices to
   * @param pattern  node pattern to match
   * @param context  command context
   * @param idSeek   optional ids to fetch by RID, see {@link IdSeekValues#find}
   */
  public MatchNodeStep(final String variable, final NodePattern pattern, final CommandContext context,
                       final InListValues idSeek) {
    this(variable, pattern, context, idSeek, null);
  }

  /**
   * Creates a match node step with ID filter and inline WHERE predicate pushdown.
   *
   * @param variable    variable name to bind vertices to
   * @param pattern     node pattern to match
   * @param context     command context
   * @param idSeek      optional ids to fetch by RID, see {@link IdSeekValues#find}
   * @param whereFilter optional inline WHERE predicate for pushdown filtering
   */
  public MatchNodeStep(final String variable, final NodePattern pattern, final CommandContext context,
                       final InListValues idSeek, final BooleanExpression whereFilter) {
    super(context);
    this.variable = variable;
    this.pattern = pattern;
    this.idSeek = idSeek;
    this.evaluator = new ExpressionEvaluator(new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance()));
    this.dynamicIdExpression = whereFilter != null ? findIdValueExpression(whereFilter) : null;
    this.dynamicIdReadsOnlyTheRow = dynamicIdExpression != null
        && !WhereClause.collectExpressionVariables(dynamicIdExpression).contains(variable);
    // When the dynamic ID expression handles {@code id(variable) = X} via runtime RID lookup, the
    // same predicate is still present in the WHERE pushdown filter. Re-evaluating it row-by-row
    // would be wasted work, and after id() became Neo4j-compatible (returns Long instead of an RID
    // string, issue #4183) the cross-type comparison Long vs. String/Identifiable would drop the
    // row entirely. Strip the predicate here so the pushdown only carries predicates that the
    // dynamic ID lookup does not already cover. The static idFilter case is handled upstream in
    // {@code CypherExecutionPlan.extractPushdownFilter}.
    this.whereFilter = dynamicIdExpression != null
        ? stripIdEqualityForVariable(whereFilter, variable)
        : whereFilter;
    this.inListSeeks = this.whereFilter != null ? findInListSeeks(this.whereFilter) : List.of();
    this.rangeBounds = this.whereFilter != null ? findRangeBounds(this.whereFilter) : List.of();
  }

  /**
   * Removes every top-level {@code id(variable) = X} or {@code elementId(variable) = X} equality predicate (in either argument order) from an AND chain.
   * Returns {@code null} when the entire expression was the stripped predicate. Used together with the dynamic ID lookup so the same predicate is not
   * re-evaluated in the row-by-row WHERE filter.
   */
  private static BooleanExpression stripIdEqualityForVariable(final BooleanExpression expr, final String variable) {
    if (expr == null)
      return null;

    if (expr instanceof ComparisonExpression comp
        && comp.getOperator() == ComparisonExpression.Operator.EQUALS
        && (isIdFunctionOn(comp.getLeft(), variable) || isIdFunctionOn(comp.getRight(), variable)))
      return null;

    if (expr instanceof LogicalExpression logical && logical.getOperator() == LogicalExpression.Operator.AND) {
      final BooleanExpression leftStripped = stripIdEqualityForVariable(logical.getLeft(), variable);
      final BooleanExpression rightStripped = stripIdEqualityForVariable(logical.getRight(), variable);
      if (leftStripped != null && rightStripped != null)
        return new LogicalExpression(LogicalExpression.Operator.AND, leftStripped, rightStripped);
      if (leftStripped != null)
        return leftStripped;
      return rightStripped;
    }

    return expr;
  }

  private static boolean isIdFunctionOn(final Expression expr, final String variable) {
    if (!(expr instanceof FunctionCallExpression func))
      return false;
    final String name = func.getFunctionName();
    if (!("id".equalsIgnoreCase(name) || "elementid".equalsIgnoreCase(name)) || func.getArguments().size() != 1)
      return false;
    final Expression arg = func.getArguments().get(0);
    return arg instanceof VariableExpression varExpr && variable.equals(varExpr.getVariableName());
  }

  /** The variable this step binds. */
  public String getVariable() {
    return variable;
  }

  /**
   * The WHERE predicate this step decides on every row it passes on, or {@code null}. It is the pushdown it was given minus the
   * {@code id(variable) = X} equality its dynamic id lookup enforces instead, so the planner can leave exactly these conjuncts out of
   * the clause's filter (issue #11102).
   */
  public BooleanExpression getWhereFilter() {
    return whereFilter;
  }

  @Override
  public void close() {
    if (openScan != null) {
      openScan.releaseReadAhead();
      openScan = null;
    }
    if (openSeek != null) {
      openSeek.close();
      openSeek = null;
    }
    closeRangeFetcher();
    super.close();
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    final boolean hasInput = prev != null;
    // A scan whose filters reject every record spends the whole scan inside a single hasNext(), so the command
    // deadline has to be tested inside the scan loop rather than between two batches (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);

    return new ResultSet() {
      private       ResultSet              prevResults        = null;
      private       Iterator<Identifiable> iterator           = null;
      private final List<Result>           buffer             = new ArrayList<>();
      private       int                    bufferIndex        = 0;
      private       boolean                finished           = false;
      private       Result                 currentInputResult = null;
      // The inline property map resolved against currentInputResult: an expression in it ({k: toInteger(rand() * 10)}) is
      // evaluated once per input row, and the same value is used to look the vertex up and to check every candidate. Two
      // evaluations of a non-deterministic one drew two values, and the vertex found with the first failed the check with the
      // second (issue #12179)
      private       Map<String, Object>    rowProperties      = null;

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
        return buffer.get(bufferIndex++);
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;

        if (hasInput) {
          // Chained mode: for each input result, add matched nodes
          if (prevResults == null) {
            prevResults = prev.syncPull(context, nRecords);
          }

          // Process input results and add our matched nodes
          while (buffer.size() < n) {
            guard.check();
            // If we've exhausted nodes for current input, get next input
            if (iterator == null || !iterator.hasNext()) {
              if (!prevResults.hasNext()) {
                finished = true;
                break;
              }
              currentInputResult = prevResults.next();
              rowProperties = InlineProperties.resolveAll(pattern.getProperties(), currentInputResult, context);

              // Check if the variable is already bound in the input result.
              // This happens in OPTIONAL MATCH when a variable from a previous MATCH
              // is reused (e.g., MATCH (a)...(c) OPTIONAL MATCH (a)-[r]->(c)).
              // In this case, use the bound vertex directly instead of scanning all vertices.
              if (variable != null && currentInputResult.listsProperty(variable)) {
                final Object boundValue = currentInputResult.getProperty(variable);
                if (boundValue instanceof Vertex) {
                  final Vertex boundVertex = (Vertex) boundValue;
                  if (matchesAllLabelsBound(boundVertex, currentInputResult) && matchesProperties(boundVertex, rowProperties))
                    iterator = Collections.singletonList((Identifiable) boundVertex).iterator();
                  else
                    iterator = Collections.<Identifiable>emptyList().iterator();
                } else {
                  iterator = Collections.<Identifiable>emptyList().iterator();
                }
              } else {
                iterator = getVertexIterator(currentInputResult, rowProperties);
              }
            }

            // Match nodes and add to input result
            if (iterator.hasNext()) {
              final long begin = context.isProfiling() ? System.nanoTime() : 0;
              try {
                if (context.isProfiling())
                  rowCount++;

                final Identifiable identifiable = iterator.next();
                // Load the record if it's not already loaded. A RID drawn from
                // cachedFullScanCandidates (see getVertexIterator) can outlive the vertex it names -
                // a downstream DELETE for an earlier outer row can remove it before a later re-open
                // replays the cached list - so, like every other step in this codebase that resolves
                // a previously-captured RID (FetchFromRidsStep, MatchRelationshipStep, ...), a vertex
                // that no longer exists is skipped rather than surfaced as an uncaught exception.
                final Document record;
                try {
                  record = identifiable.asDocument();
                } catch (final RecordNotFoundException e) {
                  continue;
                }
                if (record instanceof Vertex) {
                  final Vertex vertex = (Vertex) record;

                  // Apply label and property filters
                  if (!matchesAllLabels(vertex, currentInputResult) || !matchesProperties(vertex, rowProperties))
                    continue;

                  // Copy input result and add our vertex
                  final ResultInternal result = new ResultInternal();
                  if (currentInputResult != null) {
                    for (final String prop : currentInputResult.getPropertyNames()) {
                      result.setProperty(prop, currentInputResult.getProperty(prop));
                    }
                  }
                  result.setProperty(variable, vertex);

                  // Apply inline WHERE filter (predicate pushdown)
                  if (whereFilter != null && !whereFilter.evaluate(result, context))
                    continue;

                  buffer.add(result);
                }
              } finally {
                if (context.isProfiling())
                  cost += System.nanoTime() - begin;
              }
            }
          }
        } else {
          // Standalone mode: no input, create fresh results
          // Initialize iterator on first call
          if (iterator == null) {
            rowProperties = InlineProperties.resolveAll(pattern.getProperties(), null, context);
            iterator = getVertexIterator(null, rowProperties);
          }

          // Fetch up to n vertices
          while (buffer.size() < n && iterator.hasNext()) {
            guard.check();
            final long begin = context.isProfiling() ? System.nanoTime() : 0;
            try {
              if (context.isProfiling())
                rowCount++;

              final Identifiable identifiable = iterator.next();

              // Load the record if it's not already loaded. An index cursor answers RIDs, and a vertex a concurrent commit
              // deleted since it answered is skipped, as the chained branch above does (issue #14058)
              final Document record;
              try {
                record = identifiable.asDocument();
              } catch (final RecordNotFoundException e) {
                continue;
              }
              if (record instanceof Vertex) {
                final Vertex vertex = (Vertex) record;

                // Apply label and property filters
                if (!matchesAllLabels(vertex) || !matchesProperties(vertex, rowProperties))
                  continue;

                // Create result with vertex bound to variable
                final ResultInternal result = new ResultInternal();
                result.setProperty(variable, vertex);

                // Apply inline WHERE filter (predicate pushdown)
                if (whereFilter != null && !whereFilter.evaluate(result, context))
                  continue;

                buffer.add(result);
              }
            } finally {
              if (context.isProfiling())
                cost += System.nanoTime() - begin;
            }
          }

          if (!iterator.hasNext()) {
            finished = true;
          }
        }
      }

      @Override
      public void close() {
        MatchNodeStep.this.close();
      }
    };
  }

  /**
   * Gets an iterator for vertices matching the pattern.
   * OPTIMIZATION: Uses indexes for property equality constraints when available.
   * Supports composite indexes with partial key matching (leftmost prefix).
   * OPTIMIZATION: Uses ID filter when available to return single vertex.
   */
  private Iterator<Identifiable> getVertexIterator(final Result currentInputResult, final Map<String, Object> rowProperties) {
    if (cachedFullScanCandidates != null) {
      if (committedBatchesBefore != null && committedBatchesBefore.moved())
        bringSnapshotUpToCommittedBatches();
      return cachedFullScanCandidates.iterator();
    }

    final Iterator<Identifiable> computed = computeVertexIterator(currentInputResult, rowProperties);

    // prev != null: only a chained match re-opens this scan per outer input row, which is the only
    // situation where a live re-open can observe a downstream write made mid-query (issue #6602). The
    // bug this guards against can only occur from the SECOND re-open onward - the first open can never
    // observe a downstream write, since nothing downstream has run yet - so the first pass stays fully
    // lazy/streaming (recordingIterator only records what the caller actually consumes) rather than
    // eagerly draining the whole candidate set. That preserves LIMIT push-down/short-circuiting for the
    // common case where the outer input produces exactly one row (e.g.
    // MATCH (a:Anchor {id:$x}), (n) RETURN a, n LIMIT 5) - this scan is opened once, caching would buy
    // it nothing, and eagerly draining it would turn an O(LIMIT) scan into an O(N) one.
    if (prev != null && isRowIndependentFullScan())
      return recordingIterator(computed);

    return computed;
  }

  /**
   * Brings the snapshot up to what the batches of a {@code CALL { } IN TRANSACTIONS} before this step committed since it was
   * taken (issue #14803): the rows of a batch reach this step after the batch committed, and replaying the snapshot as it was
   * answered them with the records of the first batch only, in the state they were scanned in.
   * <p>
   * The records it holds are read again, so they carry what the batches wrote and one a batch deleted is gone, and the vertices
   * the batches created that the pattern's labels can match are added. The type is deliberately not scanned again: a scan also
   * meets what the clauses after this MATCH wrote for the rows of the batches before, and the MATCH would grow from its own
   * writes at every batch boundary, which is what the snapshot is there to prevent (issue #6602). It also costs one read per
   * record the snapshot holds and per vertex created, once per batch, whatever the size of the type.
   * <p>
   * A candidate held as a RID (an index answered it) is read per row anyway, and stays a RID.
   */
  private void bringSnapshotUpToCommittedBatches() {
    final Database database = context.getDatabase();
    // Compacted in place: the snapshot is only ever the ArrayList recordingIterator filled
    final List<Identifiable> snapshot = cachedFullScanCandidates;
    int kept = 0;
    for (int i = 0; i < snapshot.size(); i++) {
      Identifiable candidate = snapshot.get(i);
      if (!(candidate instanceof RID))
        try {
          candidate = database.lookupByRID(candidate.getIdentity(), true);
        } catch (final RecordNotFoundException e) {
          continue;
        }
      snapshot.set(kept++, candidate);
    }
    if (kept < snapshot.size())
      snapshot.subList(kept, snapshot.size()).clear();

    final List<RID> created = committedBatchesBefore.createdVertices();
    if (!created.isEmpty()) {
      // A scan of the types only meets their records: a vertex of a type the labels do not select is not a candidate, and
      // is not loaded. The labels are static here, a pattern with dynamic ones is never kept
      final Schema schema = database.getSchema();
      final List<String> labels = pattern.getLabels();
      final boolean disjunction = pattern.isLabelDisjunction();
      for (int i = 0; i < created.size(); i++) {
        final RID rid = created.get(i);
        if (!Labels.matches(schema.getTypeByBucketId(rid.getBucketId()), labels, disjunction))
          continue;
        try {
          snapshot.add(database.lookupByRID(rid, true));
        } catch (final RecordNotFoundException e) {
          // Deleted by a later batch
        }
      }
    }
    committedBatchesBefore.seen();
  }

  /**
   * Asks every {@code CALL { } IN TRANSACTIONS} before this step to report the batches it commits from now on: called when the
   * snapshot is taken, which has seen everything committed until then. A CALL after this step is not asked: what its batches
   * write is written after this MATCH.
   */
  private void watchCommittedBatchesBefore() {
    ExecutionStepInternal step = prev;
    while (step != null) {
      if (step instanceof SubqueryStep subquery && subquery.isInTransactions()) {
        if (committedBatchesBefore == null)
          committedBatchesBefore = new SubqueryStep.CommittedBatches();
        subquery.watchCommittedBatches(committedBatchesBefore);
      }
      step = step instanceof AbstractExecutionStep chained ? chained.getPrev() : null;
    }
  }

  /**
   * Wraps {@code source} - a freshly computed, row-independent candidate iterator - so it streams lazily
   * exactly like the pre-fix behaviour, while recording every element as the caller consumes it. Only once
   * {@code source} reports {@code hasNext() == false} (fully drained) does the recording get promoted to
   * {@link #cachedFullScanCandidates}, so a genuine second {@link #getVertexIterator} call - the only
   * situation issue #6602 can occur in - replays the cache instead of re-opening a live cursor. If the
   * caller never drains {@code source} to exhaustion (e.g. a LIMIT satisfied after one row, with no second
   * outer row ever produced), no full scan ever happens and no cache is ever populated - exactly the
   * pre-fix cost profile for that case.
   */
  private Iterator<Identifiable> recordingIterator(final Iterator<Identifiable> source) {
    final List<Identifiable> recorded = new ArrayList<>();
    return new Iterator<>() {
      @Override
      public boolean hasNext() {
        final boolean hasNext = source.hasNext();
        if (!hasNext && cachedFullScanCandidates == null) {
          cachedFullScanCandidates = recorded;
          watchCommittedBatchesBefore();
        }
        return hasNext;
      }

      @Override
      public Identifiable next() {
        final Identifiable next = source.next();
        recorded.add(next);
        return next;
      }
    };
  }

  /**
   * True when this pattern's candidate set cannot vary from one input row to the next, so the iterator
   * {@link #computeVertexIterator} returns is safe to materialize once and replay for every later re-open
   * (see {@link #cachedFullScanCandidates}): no ID filter (static or dynamic) and no dynamic labels - either
   * of those can resolve to a different, row-dependent target regardless of label count.
   * <p>
   * Properties and a WHERE-driven equality predicate on <b>this pattern's own variable</b> only disqualify a
   * <b>single-label</b> pattern: that is the only branch of {@code computeVertexIterator}
   * ({@code tryFindAndUseIndex}, {@code tryFindAndUseIndexFromWhere}, {@code tryPartitionPrunedIterator})
   * where a property value or such a predicate can steer the scan itself to a row-dependent index/partition
   * lookup. A label-less or multi-label pattern never takes any of those branches regardless of
   * properties/whereFilter - it always resolves the same full type scan - and both are applied there only as
   * post-fetch per-row filters (see {@code matchesProperties}/the {@code whereFilter.evaluate} call in this
   * step's chained-mode fetch loop), which does not affect what the candidate set is.
   * <p>
   * It takes one other branch, the seek of the indexes that cover the pinned properties, or the list of values the WHERE filter
   * pins one to ({@link #tryFindAndUseIndexAcrossTypes}, issues #12522 and #12546), and a value the input row decides makes its
   * candidates differ from row to row: that branch says so in {@link #candidatesDependOnTheRow}, which is what is read first
   * below. The values that pin it are the same for every row otherwise, and so are the candidates.
   * <p>
   * {@code whereFilter} itself is checked structurally rather than just for {@code != null}:
   * {@code tryFindAndUseIndexFromWhere} only ever acts on a {@code variable.property = <expr>} (or reversed)
   * equality it can find inside {@code whereFilter}'s top-level AND-chain (see
   * {@link #extractEqualityPredicates}, which recurses through AND only, exactly like this check). A pushed
   * -down predicate that mentions unrelated variables - e.g. an UNWIND alias a WHERE clause filters on, with
   * nothing to do with this pattern's own variable - can never route there, so it must not disable caching.
   */
  private boolean isRowIndependentFullScan() {
    if (candidatesDependOnTheRow)
      // The index seek answered a value the row decides, so the candidates of this row are not the candidates of
      // the next one (issue #12522)
      return false;
    if (idSeek != null || dynamicIdExpression != null || pattern.hasDynamicLabels())
      return false;
    final List<String> labels = pattern.getLabels();
    if (labels != null && labels.size() == 1) {
      if (pattern.getProperties() != null && !pattern.getProperties().isEmpty())
        return false;
      if (whereFilterHasEqualityPredicateOnOwnVariable(whereFilter))
        return false;
      if (seeksIndexPerRow(labels.getFirst()))
        return false;
      if (seeksRangePerRow(labels.getFirst()))
        return false;
    }
    return true;
  }

  /**
   * True when a range of the WHERE filter is sought from an index between bounds only the input row can tell (issue #12664): every
   * row then gets its own candidates, and the walk of the label that answers a row whose bounds the index cannot take must not be
   * replayed for the rows whose bounds it can. Only a read-only statement seeks such a range (see {@link #tryRangeIndexSeek}), so a
   * statement that writes keeps the candidates it cached.
   */
  private boolean seeksRangePerRow(final String label) {
    if (rangeBounds.isEmpty() || rangeSeekDeclined || !Boolean.TRUE.equals(context.getVariable(READ_ONLY_STATEMENT_KEY)))
      return false;
    DocumentType type = null;
    for (int i = 0; i < rangeBounds.size(); i++) {
      final RangeBound bound = rangeBounds.get(i);
      if (bound.rowIndependent())
        continue;
      if (type == null) {
        if (!context.getDatabase().getSchema().existsType(label))
          return false;
        type = context.getDatabase().getSchema().getType(label);
      }
      if (rangeIndexOf(type, bound.propertyName()) != null)
        return true;
    }
    return false;
  }

  /**
   * True when an IN-list of the WHERE filter is seeked from an index with keys only the input row can tell: every row then gets
   * its own candidates. A fixed list gives every row the same ones, and a list over a property no index covers is not seeked at
   * all, so neither keeps the candidates from being cached.
   */
  private boolean seeksIndexPerRow(final String label) {
    DocumentType type = null;
    for (final InListSeek seek : inListSeeks) {
      if (seek.rowIndependent())
        continue;
      if (type == null) {
        if (!context.getDatabase().getSchema().existsType(label))
          return false;
        type = context.getDatabase().getSchema().getType(label);
      }
      if (singlePropertyIndex(type, seek.propertyName()) != null)
        return true;
    }
    return false;
  }

  /**
   * Structural (not value-resolving) mirror of {@link #extractEqualityPredicates}'s predicate recognition:
   * true if {@code expr}'s top-level AND-chain contains a {@code variable.property = <expr>} (or reversed)
   * comparison against this step's own {@link #variable}, regardless of whether that expression could
   * actually be resolved for any given row. Recursing through AND only (not OR/XOR, and NOT only over an
   * inequality, which is the equality it negates) matches
   * {@code extractEqualityPredicates} exactly: a predicate {@code extractEqualityPredicates} can never reach
   * is not something {@code tryFindAndUseIndexFromWhere} can act on either, so it must not disqualify caching.
   */
  private boolean whereFilterHasEqualityPredicateOnOwnVariable(final BooleanExpression expr) {
    if (expr instanceof ComparisonExpression comp) {
      if (comp.getOperator() != ComparisonExpression.Operator.EQUALS)
        return false;
      return isPropertyAccessOnOwnVariable(comp.getLeft()) || isPropertyAccessOnOwnVariable(comp.getRight());
    }
    if (expr instanceof LogicalExpression logical) {
      if (logical.getOperator() == LogicalExpression.Operator.AND)
        return whereFilterHasEqualityPredicateOnOwnVariable(logical.getLeft())
            || whereFilterHasEqualityPredicateOnOwnVariable(logical.getRight());
      // NOT (variable.property <> v), the equality extractEqualityPredicates reads from it (issue #12281)
      final ComparisonExpression inequality = logical.getNegatedInequality();
      return inequality != null && (isPropertyAccessOnOwnVariable(inequality.getLeft())
          || isPropertyAccessOnOwnVariable(inequality.getRight()));
    }
    return false;
  }

  private boolean isPropertyAccessOnOwnVariable(final Expression expr) {
    return expr instanceof PropertyAccessExpression propAccess && variable.equals(propAccess.getVariableName());
  }

  /**
   * The records at {@code rids}, in order, without the ones that do not exist or whose type does not carry the labels of the pattern;
   * properties are checked by the caller. A lookup by id reaches a record of ANY type, so the type is read from the bucket of the id
   * and a record of another type is not loaded (issue #13156). Looked up one at a time as the rows are pulled, so a LIMIT stops the
   * lookups and the command deadline is checked before each.
   */
  private Iterator<Identifiable> lookUpIds(final List<RID> rids, final List<String> labels) {
    if (rids.isEmpty())
      return Collections.emptyIterator();
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    return new Iterator<>() {
      private int          position = 0;
      private Identifiable next     = null;

      @Override
      public boolean hasNext() {
        while (next == null && position < rids.size()) {
          guard.check();
          final RID rid = rids.get(position++);
          final DocumentType type = context.getDatabase().getSchema().getTypeByBucketId(rid.getBucketId());
          if (!(type instanceof VertexType) || !Labels.matches(type, labels, pattern.isLabelDisjunction()))
            continue;
          try {
            next = context.getDatabase().lookupByRID(rid, true);
          } catch (final RecordNotFoundException e) {
            // no record at that address: no node has that id
          }
        }
        return next != null;
      }

      @Override
      public Identifiable next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Identifiable result = next;
        next = null;
        return result;
      }
    };
  }

  private Iterator<Identifiable> computeVertexIterator(final Result currentInputResult, final Map<String, Object> rowProperties) {
    candidatesDependOnTheRow = false;
    // OPTIMIZATION: Resolve the ids - either static (from plan time) or dynamic (from runtime).
    // The static ids are literals/parameters, one or a list (issue #12134); dynamicIdExpression handles expressions like
    // BatchEntry.destRID that can only be resolved with the current input row (issue #3864).
    // This is critical for performance when matching by ID (e.g., WHERE ID(a) = "#1:0")
    // Without this optimization, MATCH (a),(b) WHERE ID(a) = x AND ID(b) = y
    // would create a Cartesian product of ALL vertices before filtering
    if (idSeek != null) {
      final List<String> idLabels = resolveEffectiveLabels(currentInputResult);
      // The walk of the labels this lookup replaces is refused whatever the ids are (issues #12663, #12134)
      for (int i = 0; i < idLabels.size(); i++) {
        final String label = idLabels.get(i);
        requireReadable(context.getDatabase().getSchema().getTypeOrNull(label), label);
      }
      return lookUpIds(IdSeekValues.resolve(idSeek, context), idLabels);
    }

    if (dynamicIdExpression != null && currentInputResult != null) {
      final Object resolved = evaluator.evaluate(dynamicIdExpression, currentInputResult, context);
      // id(n) = null is never true, and the equality was stripped from the filter: falling through would scan the whole type for a
      // row that cannot match (issue #13236)
      if (resolved == null && dynamicIdReadsOnlyTheRow)
        return Collections.emptyIterator();
      if (resolved != null) {
        final String dynamicId;
        if (resolved instanceof Identifiable identifiable)
          dynamicId = identifiable.getIdentity().toString();
        else if (resolved instanceof Number number)
          dynamicId = IdFunction.decodeLongToRidString(number.longValue());
        else
          dynamicId = resolved.toString();
        // A scan of the type only meets records of the type, but a lookup by id reaches a record of ANY type: it answers for the node
        // only when its type carries the labels of the pattern, as (n:Chunk) WHERE id(n) = <id of an Entity> matches nothing (the
        // type is read from the bucket of the id, so a record of another type is not loaded; issue #13156)
        final List<String> idLabels = resolveEffectiveLabels(currentInputResult);
        try {
          final RID rid = context.getDatabase().newRID(dynamicId);
          if (!Labels.matches(context.getDatabase().getSchema().getTypeByBucketId(rid.getBucketId()), idLabels,
              pattern.isLabelDisjunction()))
            return List.<Identifiable>of().iterator();
          final Identifiable vertex = context.getDatabase().lookupByRID(rid, true);
          return List.of(vertex).iterator();
        } catch (final Exception e) {
          // Invalid ID format or record not found - return empty iterator
          return List.<Identifiable>of().iterator();
        }
      }
    }

    final List<String> labels = resolveEffectiveLabels(currentInputResult);

    if (!labels.isEmpty()) {
      if (labels.size() == 1) {
        // Single label - polymorphic iteration (existing behavior). Resolve the type once and
        // reuse the reference: every {@code getSchema().getType(label)} walks the type map, and
        // this block runs per MATCH iteration, so the redundant lookups landed on a hot path.
        final String label = labels.get(0);

        // If the label does not exist in the schema, the match yields no rows
        // (matches Neo4j semantics, issue #4090). Skip all index/iteration logic.
        if (!context.getDatabase().getSchema().existsType(label))
          return Collections.emptyIterator();

        final DocumentType type = context.getDatabase().getSchema().getType(label);

        // A non-vertex type with the same name (edge/document type) matches no node pattern: labels
        // and relationship types are separate namespaces in Cypher, so yield 0 rows instead of
        // failing with a ClassCastException while casting edges to vertices (issue #5194)
        if (!(type instanceof VertexType)) {
          // ...except a time-series type: a static label naming one was refused at planning, a dynamic one is only known
          // here, and zero rows would read as a series with no samples (issue #10440)
          Labels.requireNotTimeSeriesType(type, "label");
          return Collections.emptyIterator();
        }

        // An index seek of the type, which every branch below that has a property or a WHERE filter to seek by may make, loads a
        // record only when the index holds the key: asked afterwards, the permission would refuse the statement for a key the type
        // holds and answer for one it does not (issue #12663). The walk is refused by its bucket whatever the key is
        if ((pattern.hasProperties() && !pattern.getProperties().isEmpty()) || whereFilter != null)
          requireReadable(type, label);

        // OPTIMIZATION: Check if we can use an index for property lookup
        if (type != null && pattern.hasProperties() && !pattern.getProperties().isEmpty()) {
          // Try to find an index that matches the property constraints
          // Support composite indexes with partial keys (leftmost prefix matching)
          final Iterator<Identifiable> indexedIter = tryFindAndUseIndex(type, label, rowProperties, false);
          if (indexedIter != null)
            return indexedIter;
        }

        // OPTIMIZATION: Check if WHERE clause has equality predicates that can use an index.
        // Runs for both input-driven MATCH (e.g. UNWIND...MATCH...WHERE a.id = e.src_id, where the
        // predicate references an UNWIND variable) and a leading/seed MATCH with a constant or
        // parameter predicate (WHERE p.id = 42), which has no input row. Without this, a write
        // statement whose leading MATCH is routed to the legacy path (e.g. MATCH...CREATE...CREATE)
        // would full-scan the type instead of using the unique index (issue #5107). Predicate values
        // that cannot be resolved without an input row are skipped inside extractEqualityPredicates,
        // falling back to the full scan + row-level whereFilter, so correctness is preserved.
        if (type != null && whereFilter != null) {
          final Iterator<Identifiable> indexedIter = tryFindAndUseIndexFromWhere(type, label, currentInputResult, false);
          if (indexedIter != null)
            return indexedIter;
        }

        // OPTIMIZATION: no whole-key index answers the pattern or the WHERE clause, so a leading prefix of a composite index
        // may (issue #11576). Tried only after every whole-key choice: an exact lookup beats a range, a UNIQUE one included.
        if (type != null && pattern.hasProperties() && !pattern.getProperties().isEmpty()) {
          final Iterator<Identifiable> prefixIter = tryFindAndUseIndex(type, label, rowProperties, true);
          if (prefixIter != null)
            return prefixIter;
        }
        if (type != null && whereFilter != null) {
          final Iterator<Identifiable> prefixIter = tryFindAndUseIndexFromWhere(type, label, currentInputResult, true);
          if (prefixIter != null)
            return prefixIter;
        }

        // OPTIMIZATION: Partition-aware bucket pruning. When the type uses a partitioned bucket
        // strategy and the node-pattern's inline properties bind every partition property to a
        // literal, switch the full-scan fallback to a single-bucket iteration. The partition
        // strategy invariant guarantees every match for those property values lives in the
        // hash-target bucket, so iterating other buckets is wasted work. Skipped when the type's
        // {@code needsRepartition} flag is set (with a throttled WARNING).
        // <p>
        // Use {@code !getProperties().isEmpty()} directly: {@link NodePattern#hasProperties}
        // is true when there are inline properties OR a parameter-form ({$props}); the latter
        // can't be evaluated at plan time and pruning would have to bail anyway.
        // <p>
        // <b>Asymmetry vs. SQL.</b> The SQL planner (see
        // {@code SelectExecutionPlanner#derivePartitionPrunedClusters}) prunes the bucket set
        // before the index-vs-scan decision, so even index-based fetch steps inherit the pruned
        // cluster filter. This Cypher path runs as a full-scan fallback only - the two
        // {@code tryFindAndUseIndex*} branches above intentionally pre-empt it because an index
        // already constrains the result set tightly enough that the per-bucket fanout is not
        // the bottleneck. Correctness is preserved either way; the optimisation is just
        // narrower on the Cypher side. If we ever want full SQL parity, the bucket prune would
        // have to feed into the index-iteration step rather than gate a separate iterator path.
        if (type != null && !pattern.getProperties().isEmpty()) {
          final Iterator<Identifiable> partitionedIter = tryPartitionPrunedIterator(type, label);
          if (partitionedIter != null)
            return partitionedIter;
        }

        // No index available - a chained match re-opens this scan per outer row, which a transient hash answers
        // without the repeated full scans (issue #8695)
        if (prev != null && !pattern.hasDynamicLabels() && pattern.hasProperties() && !pattern.getProperties().isEmpty()) {
          final Iterator<Identifiable> hashed = tryScanHashIndex(label, rowProperties);
          if (hashed != null)
            return hashed;
        }

        // OPTIMIZATION: no equality reaches an index, so a range or a STARTS WITH of the WHERE clause on an indexed property may
        // (issue #12664). Behind the permission asked above, like every other seek: whereFilter is not null when it has a range
        if (type != null && !rangeBounds.isEmpty()) {
          final Iterator<Identifiable> rangeIter = tryRangeIndexSeek(type, label, currentInputResult);
          if (rangeIter != null)
            return rangeIter;
        }

        // No index available - fall back to full type scan
        if (type != null) {
          @SuppressWarnings("unchecked") final Iterator<Identifiable> iter =
              (Iterator<Identifiable>) (Object) context.getDatabase().iterateType(label, true);
          return trackScan(iter);
        }
        return Collections.emptyIterator();
      }

      // Multiple labels - the iteration semantics depend on whether the labels are combined with OR
      // (disjunction, e.g. (n:A|B)) or AND (conjunction, e.g. (n:A:B)). Which types that selects is decided by
      // Labels, the one place that knows what a disjunction means, so a node pattern is scanned the same way
      // wherever it is written - here as the anchor of a MATCH, or as the start of a pattern comprehension,
      // which used to take the first label and nothing else (issues #6338, #6352).
      // <p>
      // isRowIndependentFullScan() relies on this branch never routing through the index/partition-pruning
      // branches above (tryFindAndUseIndex, tryFindAndUseIndexFromWhere, tryPartitionPrunedIterator), which is
      // why it treats properties/WHERE as safe to ignore for a multi-label pattern. If a future change ever
      // gives this branch an index/partition fast path of its own, isRowIndependentFullScan() must be revisited
      // too. It has one, tryFindAndUseIndexAcrossTypes, which reports the candidates that depend on the row itself.
      // A static label was refused when the statement was planned (TimeSeriesPatternGuard), a dynamic one is only known
      // here (issue #10440): only then are the labels looked up, so a static multi-label scan opened per row pays nothing
      if (pattern.hasDynamicLabels()) {
        final Schema schema = context.getDatabase().getSchema();
        for (int i = 0; i < labels.size(); i++)
          Labels.requireNotTimeSeriesType(schema.getTypeOrNull(labels.get(i)), "label");
      }
      // The types the labels select are the types of an unlabelled node narrowed down, and a property they pin is answered by the
      // index of the buckets of those types the same way (issue #12522)
      final Iterator<Identifiable> indexed = tryFindAndUseIndexAcrossTypes(currentInputResult, rowProperties, labels);
      if (indexed != null)
        return indexed;
      @SuppressWarnings("unchecked") final Iterator<Identifiable> labelled =
          (Iterator<Identifiable>) (Object) Labels.iterateMatchingVertices(context.getDatabase(), labels,
              pattern.isLabelDisjunction());
      return labelled;
    }

    // No label specified - iterate ALL vertex types, which is the same rule with nothing to satisfy.
    //
    // A property the pattern pins to a value is answered by the indexes that cover the vertex buckets of the
    // database, and only the buckets no index covers are walked (issue #12522). The candidates of that branch
    // report themselves in candidatesDependOnTheRow, which isRowIndependentFullScan() reads: the walk below is
    // the one it relies on to be the same for every row.
    final Iterator<Identifiable> indexed = tryFindAndUseIndexAcrossTypes(currentInputResult, rowProperties, labels);
    if (indexed != null)
      return indexed;

    @SuppressWarnings("unchecked") final Iterator<Identifiable> everyVertex =
        (Iterator<Identifiable>) (Object) Labels.iterateMatchingVertices(context.getDatabase(), labels, false);
    return everyVertex;
  }

  /**
   * Refuses the user who may not read the vertices of {@code type}, or of a type under it, before an index seek of it is tried
   * (issue #12663), as the walk of its buckets does whatever the key is. The index of a type holds the vertices of its subtypes
   * too, which may carry an access of their own, so the buckets of every one of them are asked.
   * <p>
   * A chained MATCH opens the scan once per outer row, so the label asked last is remembered: the answer cannot change while the
   * step runs, since the step lives for one execution and the user is bound to it. It is remembered only once the check passed, so
   * a refused label is refused again.
   */
  private void requireReadable(final DocumentType type, final String label) {
    if (label.equals(readableLabel))
      return;
    SecurityHelper.checkReadOnTypeAndSubTypes(context.getDatabase(), type);
    readableLabel = label;
  }

  /**
   * Answers a chained, unindexed inline-equality match from a hash built over one full scan, or returns null to
   * leave the plain scan in charge (first open, unsupported value type, type too large).
   */
  private Iterator<Identifiable> tryScanHashIndex(final String label, final Map<String, Object> rowProperties) {
    if (scanHashDeclined)
      return null;
    if (scanHashIndex == null) {
      if (!Boolean.TRUE.equals(context.getVariable(READ_ONLY_STATEMENT_KEY))) {
        scanHashDeclined = true;
        return null;
      }
      if (++unindexedScanOpens < 2)
        return null;
      if (context.getDatabase().countType(label, true) > SCAN_HASH_MAX_RECORDS) {
        scanHashDeclined = true;
        return null;
      }
      // Prefer a property whose value comes from the row (an expression): a literal or a parameter in the map is the
      // same for every row and usually the low-cardinality one ({kind: 'X', name: r.v}, {kind: $k, name: r.v}), a poor
      // key. A literal the statement cache extracted into a parameter (issue #8307) is one of those too.
      String fallback = null;
      for (final Map.Entry<String, Object> entry : pattern.getProperties().entrySet()) {
        final Object declared = entry.getValue();
        if (!ScanPropertyHashIndex.isSupported(rowProperties.get(entry.getKey())))
          continue;
        if (!(declared instanceof String) && !(declared instanceof Number) && !(declared instanceof Boolean)
            && !(declared instanceof CypherASTBuilder.ParameterReference) && !(declared instanceof ParameterExpression)) {
          scanHashProperty = entry.getKey();
          break;
        }
        if (fallback == null)
          fallback = entry.getKey();
      }
      if (scanHashProperty == null)
        scanHashProperty = fallback;
      if (scanHashProperty == null) {
        // a row whose values are null (an earlier OPTIONAL MATCH) says nothing about the next ones: give up only after a few
        if (++scanHashMisses >= 8)
          scanHashDeclined = true;
        return null;
      }

      @SuppressWarnings("unchecked") final Iterator<Identifiable> scan =
          (Iterator<Identifiable>) (Object) context.getDatabase().iterateType(label, true);
      final ScanPropertyHashIndex built = new ScanPropertyHashIndex(scan, scanHashProperty, WorkGuard.forCommandDeadline(context));
      if (!built.isSelective()) {
        scanHashDeclined = true;
        return null;
      }
      scanHashIndex = built;
    }

    final Object value = rowProperties.get(scanHashProperty);
    if (value == null)
      return Collections.emptyIterator(); // a null inline value equals nothing (InlineProperties.matchesResolvedValue)
    return ScanPropertyHashIndex.isSupported(value) ? scanHashIndex.candidates(value) : null; // null: plain scan for this row
  }

  private Iterator<Identifiable> tryPartitionPrunedIterator(final DocumentType type, final String label) {
    final String bucketName = PartitionPruning.prunedBucketName(type, pattern.getProperties(), context);
    if (bucketName == null)
      return null;

    usedPartitionBucket = bucketName;
    @SuppressWarnings("unchecked")
    final Iterator<Identifiable> iter = (Iterator<Identifiable>) (Object) context.getDatabase().iterateBucket(bucketName);
    return iter;
  }

  private Iterator<Identifiable> tryFindAndUseIndex(final DocumentType type, final String label,
      final Map<String, Object> rowProperties, final boolean prefixOnly) {
    // Property names in the order of the pattern, with the values resolved for this row
    final Map<String, Object> properties = new LinkedHashMap<>();
    for (final String propertyName : pattern.getProperties().keySet()) {
      // Parameters and dynamic expressions (e.g., e.src_id from UNWIND) were resolved against the current input result. A
      // parameter map field like $edge_data.uuid resolves from the context alone, so a bare MATCH with no input row still
      // reaches the index (issue #4909); a value that does not resolve gives up on the index rather than looking up a null
      // key, and the scan that follows filters identically.
      final Object propertyValue = rowProperties.get(propertyName);
      if (propertyValue == null)
        return null;

      properties.put(propertyName, propertyValue);
    }

    // Find the best index (longest leftmost prefix match): index [a,b,c] can be used for [a], [a,b], or [a,b,c] but not [b] or
    // [a,c]
    final IndexChoice best = bestKeyIndex(type, properties.keySet(), prefixOnly);
    if (best == null)
      return null;

    final String[] propertyNames = best.matchedProperties().toArray(new String[0]);
    final Object[] propertyValues = new Object[propertyNames.length];
    for (int i = 0; i < propertyNames.length; i++)
      propertyValues[i] = TemporalUtil.toIndexKey(properties.get(propertyNames[i]));
    return seekChosenIndex(best, label, propertyNames, propertyValues);
  }

  /**
   * An index whose leading properties a pattern binds: {@code matchedProperties} is that prefix, the whole key when
   * {@code wholeKey}.
   */
  private record IndexChoice(TypeIndex index, List<String> matchedProperties, boolean wholeKey) {
  }

  /**
   * The key index of {@code type} whose longest leftmost prefix {@code bound} covers. With {@code prefixOnly} false only an
   * index whose every property is bound is a candidate (an exact lookup); with it true only an index left partly unbound is,
   * so the caller tries every exact lookup before any range. A prefix shorter than the key is only usable on an index that
   * walks its keys in order, since it is read as the range of the keys that start with it (issue #11576); a hash index
   * answers a whole key only.
   */
  private IndexChoice bestKeyIndex(final DocumentType type, final Set<String> bound, final boolean prefixOnly) {
    IndexChoice best = null;
    for (final TypeIndex index : polymorphicIndexesOf(type)) {
      final List<String> indexProperties = index.getPropertyNamesIfExactKeyLookup();
      if (indexProperties == null)
        continue; // not a key index (a FULL_TEXT index answers by token, and misses a value with none, issue #8439) or dropped meanwhile

      int matchCount = 0;
      while (matchCount < indexProperties.size() && bound.contains(indexProperties.get(matchCount)))
        matchCount++;
      if (matchCount == 0)
        continue;

      final boolean wholeKey = matchCount == indexProperties.size();
      if (wholeKey == prefixOnly)
        continue;
      if (!wholeKey) {
        try {
          // a prefix range misses a record whose unbound column is indexed BY ITEM with no element, or is null in an index
          // that skips nulls, and reaches one with several elements several times: the scan answers those
          if (!index.supportsOrderedIterations() || !index.prefixReachesEveryRecord(matchCount))
            continue;
        } catch (final IndexException e) {
          continue; // dropped or rebuilt since it was checked: not a candidate, the scan answers
        }
      }
      if (best == null || matchCount > best.matchedProperties().size())
        best = new IndexChoice(index, indexProperties.subList(0, matchCount), wholeKey);
    }
    return best;
  }

  /**
   * Seeks the chosen index: the exact lookup for a whole key, the range of the bound prefix otherwise. Records the index for the
   * profile, named after the type that DECLARES it: an inherited index reported under the queried type would name an index that
   * does not exist (issue #7021).
   */
  private Iterator<Identifiable> seekChosenIndex(final IndexChoice choice, final String label, final String[] propertyNames,
      final Object[] propertyValues) {
    final TypeIndex index = choice.index();
    if (choice.wholeKey()) {
      usedIndexName = index.getTypeName() + "[" + String.join(", ", propertyNames) + "]";
      return lookupByKey(index, label, propertyNames, propertyValues);
    }
    // the keys around a DOUBLE or FLOAT value are read as the prefix is: up to MAX_ENTRIES whole, the rest streamed
    final Iterator<Identifiable> seek = hasLossyDecimalKey(index, propertyValues) ?
        rangeSeek(index, label, FloatingKeyBound.widenedDecimals(index.getKeyTypes(), propertyValues, false),
            FloatingKeyBound.widenedDecimals(index.getKeyTypes(), propertyValues, true), false) :
        prefixSeek(index, label, propertyValues);
    if (seek != null)
      usedIndexName = index.getTypeName() + "[" + String.join(", ", index.getPropertyNames()) + "], prefix: "
          + String.join(", ", propertyNames);
    return seek;
  }

  /**
   * The candidates of a node pinned to values whose pattern names no single type (no label, or several), read from the indexes that
   * cover the vertex buckets of the types the labels select, and from a walk of the buckets that none covers; or null when no index
   * answers the pattern and the walk of the types does (issue #12522). Which index answers which bucket is decided by
   * {@link MultiTypeNodeIndexPlan}, before anything is read. The equalities of the pattern and of the WHERE filter are tried first;
   * when none of them is answered by an index, a list of values the WHERE filter pins the node to is
   * ({@link #tryInListSeekAcrossTypes}, issue #12546).
   * <p>
   * A value the input row decides makes the candidates differ from row to row, so the seeks are made again for every row and the
   * candidates are not cached, as for a labelled node. The buckets that are walked would then be walked again for every row, where
   * they used to be walked once and cached (issues #6602, #8695): when one of them holds a record, the walk of the types answers the
   * statement instead.
   *
   * @param rowProperties the inline property map resolved for this row ({@link InlineProperties#resolveAll}), so the value sought
   *                      is the value every candidate is checked with (issue #12179)
   * @param labels        the labels of the pattern, none for an unlabelled node
   */
  private Iterator<Identifiable> tryFindAndUseIndexAcrossTypes(final Result currentInputResult,
      final Map<String, Object> rowProperties, final List<String> labels) {
    if (pattern.hasDynamicLabels())
      return null; // the types are only known per row

    final Map<String, Object> pinned = new LinkedHashMap<>();
    boolean rowDependent = false;
    for (final Map.Entry<String, Object> entry : pattern.getProperties().entrySet()) {
      final Object declared = entry.getValue();
      rowDependent |= declared instanceof Expression expression && !RowIndependentValues.isRowIndependent(expression);
      final Object value = rowProperties.get(entry.getKey());
      if (value == null) {
        // A null equals nothing: no vertex matches this row. For a value the row decides the next row has its own candidates, so
        // the none of this one must not be cached for it, nor the walk of every vertex stand in for the seek of the rows after it
        candidatesDependOnTheRow = rowDependent;
        return Collections.emptyIterator();
      }
      pinned.put(entry.getKey(), value);
    }
    // The equalities of the WHERE filter pin the node as well: (n) WHERE n.uuid = $u is the same statement as (n {uuid: $u}). A
    // predicate whose value cannot be resolved is left to the filter, which decides every candidate in any case
    final WhereEqualities whereEqualities = new WhereEqualities();
    if (whereFilter != null) {
      final Map<String, Object> fromWhere = new LinkedHashMap<>();
      extractEqualityPredicates(whereFilter, fromWhere, currentInputResult, whereEqualities);
      for (final Map.Entry<String, Object> entry : fromWhere.entrySet())
        if (pinned.putIfAbsent(entry.getKey(), entry.getValue()) == null)
          rowDependent |= whereEqualities.usedDependOnTheRow;
    }
    if (pinned.isEmpty())
      // the walk answers this row, and a row whose value the row decides is not the one every row after it will have
      candidatesDependOnTheRow = whereEqualities.anyDependsOnTheRow;
    else {
      final MultiTypeNodeIndexPlan plan =
          MultiTypeNodeIndexPlan.of(context.getDatabase().getSchema(), labels, pattern.isLabelDisjunction(), pinned);
      if (plan == MultiTypeNodeIndexPlan.UNKEYABLE)
        // an index answers the pattern, but not with this row's value: the walk answers this row, and the rows after it may be sought
        candidatesDependOnTheRow = rowDependent || whereEqualities.anyDependsOnTheRow;
      else if (plan != null) {
        plan.checkReadable(context.getDatabase());
        if (rowDependent) {
          if (plan.walksARecord(context.getDatabase()))
            return null;
          candidatesDependOnTheRow = true; // the candidates of this row are not the candidates of the next one
        }
        return new PlannedCandidates(plan.parts(), pinned, null);
      }
      // else no index answers the equalities for any row: the walk is cached as it always was
    }

    // No equality of the node is answered by an index: a list of values it is pinned to may be (issue #12546)
    return inListSeeks.isEmpty() ? null : tryInListSeekAcrossTypes(currentInputResult, labels);
  }

  /**
   * The candidates of a node pinned to a LIST of values ({@code WHERE n.uuid IN $keys}) whose pattern names no single type, read
   * from the indexes that cover the vertex buckets of the types the labels select, the way {@link #tryFindAndUseIndexAcrossTypes}
   * reads those of an equality; or null when no index answers the list and the walk of the types does (issue #12546). The index of a
   * bucket is chosen by {@link MultiTypeNodeIndexPlan#ofInList}, for the list with the fewest distinct keys when the WHERE filter
   * holds several, and each index is read one key at a time as the caller pulls, so a LIMIT that a few keys satisfy stops there.
   * <p>
   * The WHERE filter still decides every candidate: the seek only narrows them, so a list that is not answered here is answered by
   * the walk with the same rows. A list the input row decides makes the candidates differ from row to row, and is handled as an
   * equality that the row decides is.
   */
  private Iterator<Identifiable> tryInListSeekAcrossTypes(final Result currentInputResult, final List<String> labels) {
    final Schema schema = context.getDatabase().getSchema();
    InListSeek bestSeek = null;
    List<Object[]> bestKeys = null;
    MultiTypeNodeIndexPlan bestPlan = null;
    boolean walkDependsOnTheRow = false;

    for (final InListSeek seek : inListSeeks) {
      // no key type here: a RID spelled as text is not keyable by a numeric column (MultiTypeNodeIndexPlan), so the walk answers it
      // with the same reading of = (issue #11933)
      final List<Object[]> keys = resolveInListKeys(seek.in(), currentInputResult, null, () -> countOfLabels(labels));
      if (keys == null) {
        // a list this row cannot resolve (an element that is a list, a value that is not one): the walk answers this row, and the
        // list of the next row may be one a seek answers
        walkDependsOnTheRow |= !seek.rowIndependent();
        continue;
      }
      if (bestKeys != null && keys.size() >= bestKeys.size())
        continue; // not narrower than the list already chosen

      final MultiTypeNodeIndexPlan plan = MultiTypeNodeIndexPlan.ofInList(schema, labels, pattern.isLabelDisjunction(), seek.propertyName(), keys);
      if (plan == MultiTypeNodeIndexPlan.UNKEYABLE)
        // an index answers the property, but not with every key of this row's list: the next row's list may be keyable
        walkDependsOnTheRow |= !seek.rowIndependent();
      else if (plan != null) {
        bestSeek = seek;
        bestKeys = keys;
        bestPlan = plan;
      }
    }

    if (bestPlan == null) {
      candidatesDependOnTheRow |= walkDependsOnTheRow;
      return null;
    }

    bestPlan.checkReadable(context.getDatabase());
    if (!bestSeek.rowIndependent()) {
      if (!bestKeys.isEmpty() && bestPlan.walksARecord(context.getDatabase()))
        return null;
      candidatesDependOnTheRow = true; // the candidates of this row are not the candidates of the next one
    }
    // No element can equal anything (an empty list, or only nulls): the predicate is never true
    return bestKeys.isEmpty() ? Collections.emptyIterator() : new PlannedCandidates(bestPlan.parts(), null, bestKeys);
  }

  /**
   * The parts of an {@link MultiTypeNodeIndexPlan}, one after the other. A part is opened when the caller asks for the first row
   * it can answer, the way the walk of the whole database opens the walk of a type when the one before it is done: a statement
   * that stops at the first row (a LIMIT) does not seek the indexes after it, which can hold any number of entries.
   */
  private final class PlannedCandidates implements Iterator<Identifiable> {
    private final List<MultiTypeNodeIndexPlan.Part> parts;
    private final Map<String, Object>                pinned;
    private final List<Object[]>                     inListKeys;
    private       int                                nextPart = 0;
    private       Iterator<Identifiable>             current  = Collections.emptyIterator();

    /**
     * @param pinned     the values the pattern is pinned to, which the seeks are asked with; null for a list
     * @param inListKeys the keys of the list the pattern is pinned to, which every seek is asked with, one at a time; null for values
     */
    private PlannedCandidates(final List<MultiTypeNodeIndexPlan.Part> parts, final Map<String, Object> pinned,
        final List<Object[]> inListKeys) {
      this.parts = parts;
      this.pinned = pinned;
      this.inListKeys = inListKeys;
    }

    @Override
    public boolean hasNext() {
      while (!current.hasNext() && nextPart < parts.size())
        current = open(parts.get(nextPart++));
      return current.hasNext();
    }

    @Override
    public Identifiable next() {
      if (!hasNext())
        throw new NoSuchElementException();
      return current.next();
    }

    private Iterator<Identifiable> open(final MultiTypeNodeIndexPlan.Part part) {
      if (!part.isSeek())
        return walk(part);

      final TypeIndex index = part.index();
      final String[] propertyNames = part.propertyNames();
      // The index is the type's own: its declaring type is the label it is asked with, so it is not an inherited seek to filter by label
      final Iterator<Identifiable> seek;
      if (inListKeys != null)
        seek = seekKeys(index, index.getTypeName(), inListKeys);
      else {
        final Object[] propertyValues = new Object[propertyNames.length];
        for (int i = 0; i < propertyNames.length; i++)
          propertyValues[i] = TemporalUtil.toIndexKey(pinned.get(propertyNames[i]));
        seek = lookupByKey(index, index.getTypeName(), propertyNames, propertyValues);
      }
      if (seek == null)
        return walkBucketsOf(part); // a concurrent DDL took the index away: the buckets it answered for are walked instead

      recordIndexUsed(index.getTypeName() + "[" + String.join(", ", propertyNames) + "]");
      // an index covers the buckets of its sub types too, and a bucket another index answers for must not be answered twice
      return part.wholeIndex() ? seek : MultiTypeNodeIndexPlan.onlyBuckets(seek, part.buckets());
    }

    private Iterator<Identifiable> walk(final MultiTypeNodeIndexPlan.Part part) {
      if (part.typeName() != null)
        return trackScan(typeScan(part.typeName()));
      return trackScan(bucketScan(part.bucketNames()[0]));
    }

    /** The walk of the buckets a seek was to answer for, when the index cannot be read. */
    private Iterator<Identifiable> walkBucketsOf(final MultiTypeNodeIndexPlan.Part part) {
      final Schema schema = context.getDatabase().getSchema();
      final List<MultiTypeNodeIndexPlan.Part> walks = new ArrayList<>(part.buckets().cardinality());
      for (int bucketId = part.buckets().nextSetBit(0); bucketId >= 0; bucketId = part.buckets().nextSetBit(bucketId + 1)) {
        final Bucket bucket = schema.getBucketByIdIfExists(bucketId);
        if (bucket != null)
          walks.add(MultiTypeNodeIndexPlan.Part.walkOf(bucket.getName()));
      }
      return new PlannedCandidates(walks, pinned, inListKeys);
    }
  }

  /**
   * Makes {@code iter} the scan the step reads from: the one before it gives its read-ahead back, and {@link #close} gives back the
   * one this opens. Returns {@code iter}.
   */
  private Iterator<Identifiable> trackScan(final Iterator<Identifiable> iter) {
    // A CHAINED MATCH OPENS A SCAN PER INPUT ROW: THE ONE BEFORE GIVES ITS READ-AHEAD BACK
    if (openScan != null)
      openScan.releaseReadAhead();
    openScan = iter instanceof ScanPressureReporter reporter ? reporter : null;
    // ONLY A PROFILED RUN KEEPS THE SCAN FOR THE PROFILE, WHICH HOLDS A BATCH OF RECORDS: THE PROFILE IS THE ONLY READER
    if (context.isProfiling()) {
      // A CHAINED MATCH OPENS A SCAN PER INPUT ROW: THE ONES DONE STAY IN THE COUNT
      if (scanIterator != null)
        completedScansShrunkBatches.addAndGet(scanIterator.getBudgetShrunkBatches());
      scanIterator = iter instanceof ScanPressureReporter reporter ? reporter : null;
    }
    return iter;
  }

  @SuppressWarnings("unchecked")
  private Iterator<Identifiable> typeScan(final String typeName) {
    return (Iterator<Identifiable>) (Object) context.getDatabase().iterateType(typeName, false);
  }

  @SuppressWarnings("unchecked")
  private Iterator<Identifiable> bucketScan(final String bucketName) {
    return (Iterator<Identifiable>) (Object) context.getDatabase().iterateBucket(bucketName);
  }

  /** The profile names every index the step sought, once. */
  private void recordIndexUsed(final String indexName) {
    // a row-dependent value seeks the same indexes again for every row: the text is rebuilt only for a name not seen before
    if (usedIndexNames.add(indexName))
      usedIndexName = String.join(", ", usedIndexNames);
  }

  /**
   * The records whose leading key columns equal {@code prefix}, read whole before they are returned like
   * {@link #lookupByKey}'s, so a later write of the statement cannot move an entry under the walk. The step's row filter checks
   * the properties the prefix leaves out. Null when a concurrent DDL dropped or rebuilt the index meanwhile, for the scan to
   * answer.
   */
  private Iterator<Identifiable> prefixSeek(final TypeIndex index, final String label, final Object[] prefix) {
    return rangeSeek(index, label, prefix, prefix, false);
  }

  /**
   * The records whose key lies between {@code from} and {@code to}, both inclusive, read as {@link #prefixSeek} reads them: the
   * range of a prefix, or the keys around a DOUBLE or FLOAT value that a DECIMAL key is read loosely against (issue #14700).
   *
   * @param readWhole true to read every entry before returning, as {@link #lookupByKey} does for the entries of one key: the keys
   *                  around a value are not a range a statement that writes the key can be left to walk, as an entry it moves could
   *                  be read again past the entries read first. False for a prefix, which streams what is past
   *                  {@link ConsistentKeyLookup#MAX_ENTRIES} so that a LIMIT stops the read early
   */
  private Iterator<Identifiable> rangeSeek(final TypeIndex index, final String label, final Object[] from, final Object[] to,
      final boolean readWhole) {
    final IndexInternal[] subIndexes = index.getIndexesOnBuckets();
    final List<Identifiable> found = new ArrayList<>();
    IndexCursor rest = null;
    try {
      // The guarded range: past the entries read whole below, the rest streams to a caller that has no scan to fall back on, and
      // it must raise rather than end early when a concurrent DDL changes the index meanwhile (issue #14062)
      final IndexCursor cursor = index.rangeForQuery(true, from, true, to, true);
      try {
        // Up to MAX_ENTRIES entries are read whole, as seekKeys does; a prefix is less selective than a whole key, so past
        // that the rest streams as the caller pulls and a LIMIT stops the read early
        // read whole, a range of any length is bounded by the command deadline too
        final WorkGuard guard = WorkGuard.forCommandDeadline(context);
        while ((readWhole || found.size() < ConsistentKeyLookup.MAX_ENTRIES) && cursor.hasNext()) {
          guard.check();
          found.add(cursor.next());
        }
        if (cursor.hasNext())
          rest = cursor;
      } finally {
        if (rest == null)
          cursor.close();
      }
    } catch (final IndexException e) {
      return null;
    } catch (final IllegalArgumentException e) {
      if (TypeIndex.isStaleRead(index, e) || !index.isReadyForQueries())
        return null;
      throw e;
    }
    if (!index.isUnchangedSince(subIndexes)) {
      if (rest != null)
        rest.close();
      return null;
    }
    Iterator<Identifiable> result = found.iterator();
    if (rest != null) {
      final DistinctKeySeek tail = new DistinctKeySeek(context, "MatchNodeStep", index, List.of(), rest, 0, false);
      openSeek = tail;
      result = new HeadThenTail(result, tail);
    }
    return Labels.isInheritedIndex(index, label) ? Labels.filterByLabel(result, context.getDatabase(), label) : result;
  }

  /** The entries read whole, then the rest of the same range streamed. */
  private static final class HeadThenTail implements Iterator<Identifiable> {
    private final Iterator<Identifiable> head;
    private final Iterator<Identifiable> tail;

    private HeadThenTail(final Iterator<Identifiable> head, final Iterator<Identifiable> tail) {
      this.head = head;
      this.tail = tail;
    }

    @Override
    public boolean hasNext() {
      return head.hasNext() || tail.hasNext();
    }

    @Override
    public Identifiable next() {
      return head.hasNext() ? head.next() : tail.next();
    }
  }

  /**
   * Every index seekable from {@code type}, its supertypes' included: an index declared on a supertype is
   * inherited - the schema keeps a sub-index for every bucket in the hierarchy - and is exactly as seekable
   * from here as one this type declares itself. Asking for the type's OWN indexes left a child type with no
   * usable index at all, since a child cannot own a second index on a property its parent already indexes,
   * and fell back to a full label scan where SQL had always planned a fetch from the inherited index
   * (issue #7021).
   * <p>
   * Memoized because the answer is built rather than viewed (see {@link #polymorphicIndexes}) and this runs
   * once per input row on a chained MATCH.
   */
  private List<TypeIndex> polymorphicIndexesOf(final DocumentType type) {
    if (polymorphicIndexes == null || indexesResolvedForType != type) {
      indexesResolvedForType = type;
      // A filtered snapshot, not the live view of the schema map: an index being created or dropped by a concurrent DDL has no
      // type yet, or is invalid, and is not a candidate (issue #8918). Nor is a key index on the last attempt of a statement whose
      // index kept going away (issue #15397)
      polymorphicIndexes = WithoutKeyIndexes.filterReadyForQueries(type.getAllIndexes(true));
    }
    return polymorphicIndexes;
  }

  /**
   * Whether {@code key} holds a DOUBLE or FLOAT value in a slot of a DECIMAL key of {@code index}, which reads the keys around it: a
   * hash index cannot, and keeps the one key the value converts to (issue #14700).
   */
  private static boolean hasLossyDecimalKey(final TypeIndex index, final Object[] key) {
    return FloatingKeyBound.hasLossyDecimal(index.getKeyTypes(), key) && index.supportsOrderedIterations();
  }

  /**
   * Seeks {@code index} for the given key and, when the index is inherited from a supertype, filters its
   * cursor down to the records that really carry {@code label} - the step's own label check short-circuits a
   * single-label pattern on the grounds that the iterator already selected the type, which a polymorphic
   * index does not do (issue #7021).
   */
  private Iterator<Identifiable> lookupByKey(final TypeIndex index, final String label, final String[] propertyNames,
      final Object[] propertyValues) {
    // A DOUBLE or FLOAT value is equal to every decimal that narrows to it, where the index holds each under a key of its own: the keys
    // around it are read, and the properties of the pattern and the WHERE filter, evaluated on each candidate, keep the equal ones
    if (hasLossyDecimalKey(index, propertyValues))
      return rangeSeek(index, label, FloatingKeyBound.widenedDecimals(index.getKeyTypes(), propertyValues, false),
          FloatingKeyBound.widenedDecimals(index.getKeyTypes(), propertyValues, true), true);
    final Iterator<Identifiable> cursor;
    final IndexInternal[] subIndexes = index.getIndexesOnBuckets();
    try {
      cursor = context.getDatabase().lookupByKey(label, propertyNames, propertyValues);
      // The lookup is read whole before it returns: a drop that started meanwhile may have taken sub-indexes away under it
      // without an error, and the scan answers instead of a lookup that may be short (#9651)
      if (!index.isUnchangedSince(subIndexes))
        return null;
    } catch (final IndexException e) {
      // A concurrent DDL dropped or rebuilt the index after it was checked: the lookup is eager, so nothing has been returned
      // yet, and the caller scans the type instead (#9651)
      return null;
    } catch (final IllegalArgumentException e) {
      // lookupByKey answers "no index" this way, and a lookup under the drop fails with "File with id n was not found"
      if (TypeIndex.isStaleRead(index, e) || !index.isReadyForQueries())
        return null;
      throw e;
    }
    return Labels.isInheritedIndex(index, label) ? Labels.filterByLabel(cursor, context.getDatabase(), label) : cursor;
  }

  /**
   * Extracts equality predicates from the WHERE clause pushdown filter and tries to use
   * an index for lookup. This is critical for UNWIND...MATCH...WHERE patterns where
   * the WHERE references an UNWIND variable (e.g., WHERE a.id = e.src_id).
   * Without this, each UNWIND row triggers a full type scan - O(N) per row.
   * With index lookup, it's O(log N) per row.
   */
  private Iterator<Identifiable> tryFindAndUseIndexFromWhere(final DocumentType type, final String label,
      final Result currentInputResult, final boolean prefixOnly) {
    // Extract equality predicates: variable.property = <expression>
    final Map<String, Object> equalityPredicates = new LinkedHashMap<>();
    extractEqualityPredicates(whereFilter, equalityPredicates, currentInputResult);

    if (equalityPredicates.isEmpty())
      return prefixOnly ? null : tryInListIndexSeek(type, label, currentInputResult);

    // Find the best matching index (longest leftmost prefix)
    final IndexChoice best = bestKeyIndex(type, equalityPredicates.keySet(), prefixOnly);
    if (best != null) {
      final String[] propertyNames = best.matchedProperties().toArray(new String[0]);
      final Object[] propertyValues = new Object[propertyNames.length];
      // The WHERE compares with =, which reads a RID spelled as text as the id it stands for: that id is the key in a numeric
      // column (issue #11933). The inline property map above compares through InlineProperties, which does not, and keeps the text
      final Type[] keyTypes = best.index().getKeyTypes();
      for (int i = 0; i < propertyNames.length; i++)
        propertyValues[i] = RidTextKeys.keyFor(TemporalUtil.toIndexKey(equalityPredicates.get(propertyNames[i])), keyTypes, i);
      return seekChosenIndex(best, label, propertyNames, propertyValues);
    }

    return prefixOnly ? null : tryInListIndexSeek(type, label, currentInputResult);
  }

  /**
   * A {@code variable.property IN <list>} conjunct of the WHERE filter's top-level AND chain that {@link #tryInListIndexSeek}
   * may answer from an index. Found once, from the constructor: the answer is a property of the query text, and a chained MATCH
   * re-opens the step once per outer row.
   *
   * @param rowIndependent true when the list reads no variable at all (literals and parameters), so every input row seeks the
   *                       same keys and the candidates may be cached like those of a full scan
   */
  private record InListSeek(InExpression in, String propertyName, boolean rowIndependent) {
  }

  /**
   * The IN-lists of {@code expr} the index can answer: one whose elements read the node being matched cannot be, since the
   * node is not bound while its candidates are being chosen and every such element would evaluate to a null the seek would
   * take for "equals nothing". The WHERE filter, which sees the node, answers those. A list whose names are not
   * all known (a shape the collector does not model) is left to the filter too.
   */
  private List<InListSeek> findInListSeeks(final BooleanExpression expr) {
    final List<InListSeek> seeks = new ArrayList<>();
    collectInListSeeks(expr, seeks);
    return seeks.isEmpty() ? List.of() : seeks;
  }

  private void collectInListSeeks(final BooleanExpression expr, final List<InListSeek> seeks) {
    if (expr instanceof InExpression in && in.getExpression() instanceof PropertyAccessExpression property
        && isPropertyAccessOnOwnVariable(property)) {
      boolean rowIndependent = true;
      for (final Expression element : in.getList()) {
        final CypherReferencedVariables referenced = CypherReferencedVariables.of(element);
        if (referenced.referencesAny(List.of(variable)))
          return;
        rowIndependent &= referenced.getNames().isEmpty();
      }
      seeks.add(new InListSeek(in, property.getPropertyName(), rowIndependent));
    } else if (expr instanceof LogicalExpression logical && logical.getOperator() == LogicalExpression.Operator.AND) {
      collectInListSeeks(logical.getLeft(), seeks);
      collectInListSeeks(logical.getRight(), seeks);
    }
  }

  /**
   * Answers a {@code variable.property IN <list>} predicate of the WHERE filter's top-level AND chain with one seek per
   * distinct list element on a single-property index, as the optimizer's {@code NodeIndexSeek} does for an IN-list anchor.
   * Every query with an OPTIONAL MATCH runs here, and without this a {@code WHERE n.id IN $ids} scanned the whole type and
   * compared each record against every element. The WHERE filter still runs on every record the seek yields, so the seek
   * only narrows the candidates; anything it cannot answer exactly (an element that is a list or a map, a right side that
   * is not a list, a concurrent index drop) returns null and leaves the scan in charge. When several IN-lists could be
   * seeked, the one with the fewest distinct elements is.
   * <p>
   * The seek returns the records key by key in the order of the list (each key at its first place), where the scan returns them in
   * storage order. A MATCH without an ORDER BY promises neither, so a seek that restored storage order would only cost what it
   * is there to save - every record read before the first is returned, and the early stop of a LIMIT lost - for an order no other
   * index access in the engine honours (issue #10392). Under an ORDER BY the two answer alike.
   */
  private Iterator<Identifiable> tryInListIndexSeek(final DocumentType type, final String label,
      final Result currentInputResult) {
    TypeIndex bestIndex = null;
    String bestProperty = null;
    List<Object[]> bestKeys = null;

    for (final InListSeek seek : inListSeeks) {
      final TypeIndex index = singlePropertyIndex(type, seek.propertyName());
      if (index == null)
        continue;

      final List<Object[]> keys = resolveInListKeys(seek.in(), currentInputResult, index.getKeyTypes(),
          () -> context.getDatabase().countType(type.getName(), true));
      if (keys != null && (bestKeys == null || keys.size() < bestKeys.size())) {
        bestIndex = index;
        bestProperty = seek.propertyName();
        bestKeys = keys;
      }
    }
    if (bestKeys == null)
      return null;

    // No element can equal anything (an empty list, or only nulls): the predicate is never true
    final Iterator<Identifiable> seek = bestKeys.isEmpty() ? Collections.emptyIterator() : seekKeys(bestIndex, label, bestKeys);
    // Only a seek that answered is reported: a null leaves the scan in charge
    if (seek != null)
      usedIndexName = bestIndex.getTypeName() + "[" + bestProperty + "]";
    return seek;
  }

  /** What a predicate of the WHERE filter bounds the keys with: from below, from above, or to the strings that start with a prefix. */
  private enum BoundSide {
    LOWER, UPPER, PREFIX
  }

  /**
   * A {@code variable.property <op> <value>} comparison ({@code <}, {@code <=}, {@code >}, {@code >=}, on either side) or a
   * {@code variable.property STARTS WITH <value>} of the WHERE filter's top-level AND chain, which {@link #tryRangeIndexSeek} may
   * answer from an ordered index (issue #12664). Found once, from the constructor, like the IN-lists.
   *
   * @param rowIndependent true when the value reads no variable (literals and parameters), so every input row reads the same range
   */
  private record RangeBound(String propertyName, Expression value, BoundSide side, boolean inclusive, boolean rowIndependent) {
  }

  private List<RangeBound> findRangeBounds(final BooleanExpression expr) {
    final List<RangeBound> bounds = new ArrayList<>();
    collectRangeBounds(expr, bounds);
    return bounds.isEmpty() ? List.of() : bounds;
  }

  private void collectRangeBounds(final BooleanExpression expr, final List<RangeBound> bounds) {
    if (expr instanceof ComparisonExpression comp) {
      // the property on the right reads the comparison the other way round: 65 > n.age is n.age < 65
      final boolean propertyOnTheLeft = isPropertyAccessOnOwnVariable(comp.getLeft());
      if (!propertyOnTheLeft && !isPropertyAccessOnOwnVariable(comp.getRight()))
        return;
      final BoundSide side;
      final boolean inclusive;
      switch (comp.getOperator()) {
      case GREATER_THAN, GREATER_THAN_OR_EQUAL -> {
        side = propertyOnTheLeft ? BoundSide.LOWER : BoundSide.UPPER;
        inclusive = comp.getOperator() == ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL;
      }
      case LESS_THAN, LESS_THAN_OR_EQUAL -> {
        side = propertyOnTheLeft ? BoundSide.UPPER : BoundSide.LOWER;
        inclusive = comp.getOperator() == ComparisonExpression.Operator.LESS_THAN_OR_EQUAL;
      }
      default -> {
        return;
      }
      }
      final PropertyAccessExpression property = (PropertyAccessExpression) (propertyOnTheLeft ? comp.getLeft() : comp.getRight());
      addRangeBound(bounds, property.getPropertyName(), propertyOnTheLeft ? comp.getRight() : comp.getLeft(), side, inclusive);
    } else if (expr instanceof StringMatchExpression match && match.getMatchType() == StringMatchExpression.MatchType.STARTS_WITH
        && match.getExpression() instanceof PropertyAccessExpression property && isPropertyAccessOnOwnVariable(property))
      addRangeBound(bounds, property.getPropertyName(), match.getPattern(), BoundSide.PREFIX, true);
    else if (expr instanceof LogicalExpression logical && logical.getOperator() == LogicalExpression.Operator.AND) {
      collectRangeBounds(logical.getLeft(), bounds);
      collectRangeBounds(logical.getRight(), bounds);
    }
  }

  /**
   * Keeps a bound whose value can be told before the node is bound and is the same each time it is evaluated: one that reads the
   * node being matched ({@code n.a < n.b}) evaluates to null while its candidates are chosen, one whose names are not all known is
   * left to the filter, and one that draws a value ({@code rand()}) would be sought with one draw and checked with another.
   */
  private void addRangeBound(final List<RangeBound> bounds, final String propertyName, final Expression value, final BoundSide side,
      final boolean inclusive) {
    if (value == null || !RowIndependentValues.isDeterministic(value))
      return;
    final CypherReferencedVariables referenced = CypherReferencedVariables.of(value);
    if (!referenced.isComplete() || referenced.referencesAny(List.of(variable)))
      return;
    bounds.add(new RangeBound(propertyName, value, side, inclusive, RowIndependentValues.isRowIndependent(value)));
  }

  /**
   * The ordered index of {@code type} whose keys are read in the order of {@code propertyName}: one on that property alone, or else
   * a composite one that leads with it, whose entries between two values of its leading column are a contiguous range. Not a hash
   * index, which has no order to read (issue #8835); not a case-insensitive one, whose keys are folded so that no bound of the
   * statement is a bound of them (issues #8666, #8699); not a composite one a record can be missing from or stand in several
   * times ({@link TypeIndex#prefixReachesEveryRecord}).
   */
  private TypeIndex rangeIndexOf(final DocumentType type, final String propertyName) {
    TypeIndex composite = null;
    for (final TypeIndex index : polymorphicIndexesOf(type)) {
      final List<String> indexProperties = index.getPropertyNamesIfExactKeyLookup();
      if (indexProperties == null || indexProperties.isEmpty() || !indexProperties.getFirst().equals(propertyName))
        continue;
      try {
        if (!index.supportsOrderedIterations() || SelectExecutionPlanner.holdsFoldedKeys(index))
          continue;
        if (indexProperties.size() == 1)
          return index;
        if (composite == null && index.prefixReachesEveryRecord(1))
          composite = index;
      } catch (final IndexException e) {
        // dropped or rebuilt since it was checked: not a candidate, the scan answers
      }
    }
    return composite;
  }

  /**
   * Answers a range ({@code <}, {@code <=}, {@code >}, {@code >=}, one bound or two) or a {@code STARTS WITH} of the WHERE
   * filter's top-level AND chain from an ordered index on the property, as the optimizer's {@code NodeIndexRangeScan} does for the
   * same predicate (issue #12664). Every statement with a MATCH after a WITH, an UNWIND or an OPTIONAL MATCH runs here, and without
   * this the label was walked whole, once per input row, for a range of a few keys.
   * <p>
   * The WHERE filter still runs on every record the range yields, so the range only has to hold every vertex the walk would have
   * answered, and each bound narrows it on its own: a bound that cannot be told here, or is not of the kind of the key (a string
   * against a numeric key, a Cypher temporal value) is left out, never read as a key. A null bound is
   * not "no bound" either: the predicate is null for every vertex, so the AND chain it belongs to is true for none and the method
   * answers no candidate, which is what the walk would have come to after reading the whole label. With no bound left on any
   * indexed property the method returns null and the walk answers.
   * <p>
   * The walk answering a row whose bounds the index cannot take is the walk the statement ran before this seek existed, and for a
   * read-only statement it is cached and replayed for every row ({@link #isRowIndependentFullScan}). That cache is off while the
   * seek can still answer rows whose bounds only the row can tell, so the rows left to the walk, and the ranges that held too much
   * of the label to be read through the index, are counted: {@link #MAX_ROW_RANGE_SEEKS_GIVEN_WAY} of them in a row, with no row
   * answered by the index in between, stop the seeking for the rest of the statement and give the cached walk back. A statement
   * whose rows are mostly answered by the index never gets there, and one whose rows never are pays the walk a few times, not once
   * per row.
   * <p>
   * A statement that writes reads a range only between bounds that are the same for every row: such a range is read before its
   * first vertex is returned, so a key the statement moves is not met again (issue #10251), and its candidates are cached like those
   * of the walk it replaces, so a vertex the statement creates for one row is not a candidate of the next (issue #6602). Between
   * bounds the row decides, each row would read the index as the rows before it left it: the walk, which is cached, answers.
   */
  private Iterator<Identifiable> tryRangeIndexSeek(final DocumentType type, final String label, final Result currentInputResult) {
    // The large range of the row before is done with, whatever answers this row: a small range, the walk or no bound at all.
    // Without this the addresses it holds stayed until the next large range or the end of the statement
    closeRangeFetcher();
    if (rangeSeekDeclined)
      return null;
    final boolean readOnly = Boolean.TRUE.equals(context.getVariable(READ_ONLY_STATEMENT_KEY));
    if (!readOnly && followsCallInTransactions()) {
      // The candidates of a statement that writes are a snapshot, which is brought up to what the batches before this step
      // committed by reading its records again (issue #14803). The vertices of a range are not that snapshot: one a batch moves
      // into the range was never in it. The walk, whose snapshot holds every vertex of the label, answers
      rangeSeekDeclined = true;
      return null;
    }

    TypeIndex bestIndex = null;
    String bestProperty = null;
    NodeIndexRangeScan.KeyBounds bestBounds = null;
    boolean bestDependsOnTheRow = false;
    // A bound only this row can tell was left to the walk: the row is one the seek did not answer (see rangeSeeksGivenWay)
    boolean leftRowBoundToTheWalk = false;

    final int size = rangeBounds.size();
    for (int i = 0; i < size; i++) {
      final String property = rangeBounds.get(i).propertyName();
      boolean seenBefore = false;
      for (int j = 0; j < i && !seenBefore; j++)
        seenBefore = rangeBounds.get(j).propertyName().equals(property);
      if (seenBefore)
        continue;
      final TypeIndex index = rangeIndexOf(type, property);
      if (index == null)
        continue;

      Object lower = null;
      boolean lowerInclusive = false;
      Object upper = null;
      boolean upperInclusive = false;
      boolean dependsOnTheRow = false;
      for (int j = i; j < size; j++) {
        final RangeBound bound = rangeBounds.get(j);
        if (!bound.propertyName().equals(property) || (!readOnly && !bound.rowIndependent()))
          continue;
        final Object value;
        try {
          value = evaluator.evaluate(bound.value(), currentInputResult, context);
        } catch (final Exception e) {
          // A value only an input row can answer (a leading MATCH has none, and so does a variable the row does not hold), or an
          // expression that fails (a function of a value of the wrong type): the WHERE filter evaluates it again and answers, or
          // raises the error, as it does for the walk
          leftRowBoundToTheWalk |= !bound.rowIndependent();
          continue;
        }
        if (value == null) {
          // Any comparison with null is null, and so is a STARTS WITH of it: this conjunct of the top-level AND chain is true for no
          // vertex, so neither is the filter. Not read as "no bound", which would leave the walk of the label, once per row, to
          // find that out
          candidatesDependOnTheRow |= !bound.rowIndependent();
          return Collections.emptyIterator();
        }
        if (!NodeIndexRangeScan.isBoundOfKeyKind(index, value)) {
          leftRowBoundToTheWalk |= !bound.rowIndependent();
          continue;
        }
        boolean used = false;
        if (bound.side() == BoundSide.PREFIX) {
          // n.p STARTS WITH 'abc' is the range [abc, abd) (issue #8666); a prefix with no successor leaves it open above
          if (!(value instanceof String prefix) || prefix.isEmpty()) {
            leftRowBoundToTheWalk |= !bound.rowIndependent();
            continue;
          }
          if (lower == null) {
            lower = prefix;
            lowerInclusive = true;
            used = true;
          }
          final String successor = upper == null ? QueryHelper.prefixSuccessor(prefix) : null;
          if (successor != null) {
            upper = successor;
            upperInclusive = false;
            used = true;
          }
        } else if (bound.side() == BoundSide.LOWER) {
          if (lower == null) {
            lower = value;
            lowerInclusive = bound.inclusive();
            used = true;
          }
        } else if (upper == null) {
          upper = value;
          upperInclusive = bound.inclusive();
          used = true;
        }
        dependsOnTheRow |= used && !bound.rowIndependent();
      }
      if (lower == null && upper == null)
        continue;

      final NodeIndexRangeScan.KeyBounds bounds = NodeIndexRangeScan.keyBounds(index, lower, lowerInclusive, upper, upperInclusive);
      if (bounds == null) {
        // No key lies between the bounds (11.5 < n.i < 11.9 on an integer key): the predicates are true for no vertex
        candidatesDependOnTheRow |= dependsOnTheRow;
        usedIndexName = rangeSeekName(index, property);
        return Collections.emptyIterator();
      }
      if (bounds.lower() == null && bounds.upper() == null) {
        leftRowBoundToTheWalk |= dependsOnTheRow;
        continue;
      }

      // Two bounds read less than one: the first property bounded on both sides is sought, or else the first bounded at all
      final boolean closed = bounds.lower() != null && bounds.upper() != null;
      if (bestBounds == null || closed) {
        bestIndex = index;
        bestProperty = property;
        bestBounds = bounds;
        bestDependsOnTheRow = dependsOnTheRow;
        if (closed)
          break;
      }
    }
    if (bestBounds == null) {
      // The walk answers this row. A statement whose rows the index never answers (a bound the key cannot be compared with, a
      // Cypher temporal value) must get the cached walk back, not read the whole label once per row
      if (leftRowBoundToTheWalk && ++rangeSeeksGivenWay >= MAX_ROW_RANGE_SEEKS_GIVEN_WAY)
        rangeSeekDeclined = true;
      return null;
    }

    final Iterator<Identifiable> seek = seekRange(type, bestIndex, label, bestBounds, readOnly, bestDependsOnTheRow);
    // Only a seek that answered is reported: a null leaves the scan in charge
    if (seek != null) {
      candidatesDependOnTheRow |= bestDependsOnTheRow;
      usedIndexName = rangeSeekName(bestIndex, bestProperty);
    }
    return seek;
  }

  /** Whether a {@code CALL { } IN TRANSACTIONS} runs before this step, whose batches commit between two rows of it. */
  private boolean followsCallInTransactions() {
    ExecutionStepInternal step = prev;
    while (step != null) {
      if (step instanceof SubqueryStep subquery && subquery.isInTransactions())
        return true;
      step = step instanceof AbstractExecutionStep chained ? chained.getPrev() : null;
    }
    return false;
  }

  /** How the profile names a range seek: after the type that DECLARES the index (issue #7021), with the column read of a composite key. */
  private static String rangeSeekName(final TypeIndex index, final String property) {
    final List<String> indexProperties = index.getPropertyNames();
    return index.getTypeName() + "[" + String.join(", ", indexProperties) + "], range" + (indexProperties.size() > 1 ?
        ": " + property :
        "");
  }

  /**
   * The records whose key lies between {@code bounds}. Up to {@link ConsistentKeyLookup#MAX_ENTRIES} entries are read whole, as
   * {@link #prefixSeek} reads them. A range that holds more is read as {@code NodeIndexRangeScan} serves an adaptive one
   * ({@link PhysicalOrderRidFetcher}, issue #8333): its entries are read first, without loading a record, and when they are a
   * larger share of the label than a walk of it is worth, the method returns null and the walk answers; otherwise the records are
   * loaded in physical order. Either way the entries are read before the first vertex is returned, which is what lets a statement
   * that writes the key use it; one whose range is too large to hold at once is read a second time while it is served, so there
   * the walk answers a statement that writes.
   * <p>
   * Null too when a concurrent DDL dropped or rebuilt the index meanwhile, for the scan to answer.
   */
  private Iterator<Identifiable> seekRange(final DocumentType type, final TypeIndex index, final String label,
      final NodeIndexRangeScan.KeyBounds bounds, final boolean readOnly, final boolean dependsOnTheRow) {
    final IndexInternal[] subIndexes = index.getIndexesOnBuckets();
    final List<Identifiable> found = new ArrayList<>();
    Iterator<Identifiable> result;
    try {
      boolean more = false;
      final IndexCursor cursor = NodeIndexRangeScan.openAscending(index, bounds);
      try {
        while (cursor.hasNext()) {
          if (found.size() >= ConsistentKeyLookup.MAX_ENTRIES) {
            more = true;
            break;
          }
          // at the tail of a range whose remaining keys are all deleted the cursor answers null, which is not an entry
          final Identifiable entry = cursor.next();
          if (entry != null)
            found.add(entry);
        }
      } finally {
        cursor.close();
      }
      result = more ? serveLargeRange(type, index, label, bounds, readOnly, dependsOnTheRow) : found.iterator();
    } catch (final IndexException e) {
      closeRangeFetcher();
      return null;
    } catch (final IllegalArgumentException e) {
      closeRangeFetcher();
      if (TypeIndex.isStaleRead(index, e) || !index.isReadyForQueries())
        return null;
      throw e;
    }
    if (result == null)
      return null;
    if (!index.isUnchangedSince(subIndexes)) {
      closeRangeFetcher();
      return null;
    }
    rangeSeeksGivenWay = 0;
    return Labels.isInheritedIndex(index, label) ? Labels.filterByLabel(result, context.getDatabase(), label) : result;
  }

  /** The records of a range of more entries than are read whole, in physical order, or null when the walk of the label serves it better. */
  private Iterator<Identifiable> serveLargeRange(final DocumentType type, final TypeIndex index, final String label,
      final NodeIndexRangeScan.KeyBounds bounds, final boolean readOnly, final boolean dependsOnTheRow) {
    // A chained MATCH opens a range per input row: the one before is done with
    closeRangeFetcher();
    // An index declared on a supertype holds the vertices of the sibling types too. They are left out by the bucket of their
    // address, before they are counted or loaded: the share is taken of the label, and loading one asks for a permission the
    // statement does not need
    final Schema schema = Labels.isInheritedIndex(index, label) ? context.getDatabase().getSchema() : null;
    // Read per execution: the walk the range gives way to reads the buckets of the label and of its subtypes
    final long threshold = PhysicalOrderRidFetcher.scanThreshold(context.getDatabase(), type.getBucketIds(true), 1);
    final PhysicalOrderRidFetcher fetcher = new PhysicalOrderRidFetcher(() -> {
      final IndexCursor pass = NodeIndexRangeScan.openAscending(index, bounds);
      return new PhysicalOrderRidFetcher.Source() {
        @Override
        public Object next() {
          while (pass.hasNext()) {
            final Identifiable entry = pass.next();
            if (entry != null && (schema == null || Labels.carriesLabel(schema, entry, label)))
              return entry.getIdentity();
          }
          return null;
        }

        @Override
        public void close() {
          pass.close();
        }
      };
      // With no record count to take the share of, or the choice turned off, the index serves the range whatever it holds
    }, threshold < 0 ? Long.MAX_VALUE : threshold);

    final PhysicalOrderRidFetcher.Outcome outcome;
    try {
      outcome = fetcher.start(WorkGuard.forCommandDeadline(context));
    } catch (final RuntimeException | Error e) {
      fetcher.close();
      throw e;
    }
    if (outcome == PhysicalOrderRidFetcher.Outcome.SCAN
        || (outcome == PhysicalOrderRidFetcher.Outcome.PHYSICAL_ORDER_CHUNKED && !readOnly)) {
      fetcher.close();
      // The same range would be read, and given up, for every row; ranges the row decides are tried a few more times
      if (!dependsOnTheRow || ++rangeSeeksGivenWay >= MAX_ROW_RANGE_SEEKS_GIVEN_WAY)
        rangeSeekDeclined = true;
      return null;
    }

    openRangeFetcher = fetcher;
    return new Iterator<>() {
      private Object next;

      @Override
      public boolean hasNext() {
        // drained, or closed by the step: the addresses it holds are given back now, not when the statement ends
        if (next == null && openRangeFetcher == fetcher) {
          next = fetcher.nextRecord(context.getDatabase());
          if (next == null)
            closeRangeFetcher();
        }
        return next != null;
      }

      @Override
      public Identifiable next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Identifiable result = (Identifiable) next;
        next = null;
        return result;
      }
    };
  }

  private void closeRangeFetcher() {
    if (openRangeFetcher != null) {
      openRangeFetcher.close();
      openRangeFetcher = null;
    }
  }

  /**
   * The records a walk of the types the labels select reads at most: the sum of their counts, subtypes included, or of every vertex
   * type for a node with no label. A type selected by two labels is counted twice, which only keeps a seek that a tighter count would have traded for the walk.
   */
  private long countOfLabels(final List<String> labels) {
    final Schema schema = context.getDatabase().getSchema();
    long total = 0L;
    if (labels.isEmpty()) {
      // No label: the walk reads the vertices of every type
      for (final DocumentType type : schema.getTypes())
        if (type instanceof VertexType)
          total += context.getDatabase().countType(type.getName(), false);
      return total;
    }
    for (final String label : labels)
      if (schema.existsType(label))
        total += context.getDatabase().countType(label, true);
    return total;
  }

  private TypeIndex singlePropertyIndex(final DocumentType type, final String propertyName) {
    for (final TypeIndex index : polymorphicIndexesOf(type)) {
      final List<String> indexProperties = index.getPropertyNamesIfExactKeyLookup();
      if (indexProperties != null && indexProperties.size() == 1 && indexProperties.getFirst().equals(propertyName))
        return index;
    }
    return null;
  }

  /**
   * The distinct index keys of the IN-list's elements, evaluated as {@code InExpression} evaluates them; null elements are
   * dropped because they equal nothing. A RID spelled as text is the id it stands for in a numeric column (issue #11933). Null
   * when the list cannot be resolved here or holds an element that is not a plain scalar, so the scan and the WHERE filter answer
   * it (and raise the error a non-list right side deserves).
   * <p>
   * Null as well when the whole right side is a list the statement computes ({@code range(0, $max)}, a variable a WITH bound to
   * one) that holds more items than the scan reads records, and that the WHERE filter answers in constant time per record (a range
   * from its bounds, a list it does not build again per record, of texts or of numbers and booleans of the kind of the indexed
   * property, from a hash built once, see {@link InExpression#isAnsweredInConstantTime}), where the seek would build one key per item
   * and look each up. A list the filter would walk or build for every record (one holding a null, a fraction, a temporal, one of
   * another kind than the property, a comprehension that reads the row) is still sought, and so is any list but a range when no key
   * type is known (issue #13966, as {@code NodeIndexSeek} since #11890). A list the caller passed is already in memory, and seeks as
   * it always did.
   *
   * @param scanned the number of records the scan that answers in place of the seek reads, asked only for such a list
   */
  private List<Object[]> resolveInListKeys(final InExpression in, final Result currentInputResult, final Type[] keyTypes,
      final LongSupplier scanned) {
    final List<Expression> list = in.getList();
    final List<Object> elements = new ArrayList<>();
    try {
      if (list.size() == 1) {
        final Object listValue = evaluator.evaluate(list.getFirst(), currentInputResult, context);
        if (listValue instanceof Collection<?> collection) {
          if (RowIndependentValues.isComputedList(list.getFirst()) && collection.size() > scanned.getAsLong()
              && InExpression.isAnsweredInConstantTime(list.getFirst(), collection,
              keyTypes != null && keyTypes.length > 0 ? keyTypes[0] : null))
            return null;
          elements.addAll(collection);
        }
        else if (MultiValue.isSequenceArray(listValue))
          elements.addAll(MultiValue.getMultiValueAsList(listValue));
        else
          return null;
      } else
        for (final Expression element : list)
          elements.add(evaluator.evaluate(element, currentInputResult, context));
    } catch (final Exception e) {
      // An element only an input row can answer (a leading MATCH has none): the scan and the WHERE filter answer it
      return null;
    }

    return DistinctKeySeek.keysOf(elements, keyTypes);
  }

  /**
   * Every record the keys select, each once ({@link DistinctKeySeek#open}). Null when a concurrent DDL dropped or rebuilt the
   * index before the first cursor opened, for the scan to answer.
   */
  private Iterator<Identifiable> seekKeys(final TypeIndex index, final String label, final List<Object[]> keys) {
    final DistinctKeySeek distinct = DistinctKeySeek.open(context, "MatchNodeStep", index, keys);
    if (distinct == null)
      return null;
    // A new seek is only opened once the one before it is drained, so there is never more than one to close
    openSeek = distinct;
    return Labels.isInheritedIndex(index, label) ? Labels.filterByLabel(distinct, context.getDatabase(), label) : distinct;
  }

  /**
   * Pre-analyzes the WHERE filter AST to find an expression providing the RID value for
   * ID(variable) = &lt;expression&gt; patterns. Called once in the constructor so the AST
   * is not re-traversed on every input row. Supports both id() and elementId().
   *
   * @return the Expression that evaluates to the RID, or null if no ID pattern found
   */
  private Expression findIdValueExpression(final BooleanExpression expr) {
    if (expr instanceof ComparisonExpression) {
      final ComparisonExpression comp = (ComparisonExpression) expr;
      if (comp.getOperator() != ComparisonExpression.Operator.EQUALS)
        return null;

      // Check for pattern: id(variable) = <expression> or elementId(variable) = <expression>
      if (isIdFunctionOnVariable(comp.getLeft()))
        return comp.getRight();
      if (isIdFunctionOnVariable(comp.getRight()))
        return comp.getLeft();
    } else if (expr instanceof LogicalExpression) {
      final LogicalExpression logical = (LogicalExpression) expr;
      if (logical.getOperator() == LogicalExpression.Operator.AND) {
        final Expression left = findIdValueExpression(logical.getLeft());
        if (left != null)
          return left;
        return findIdValueExpression(logical.getRight());
      }
    }
    return null;
  }

  /**
   * Checks if an expression is a call to id() or elementId() on this step's variable.
   */
  private boolean isIdFunctionOnVariable(final Expression expr) {
    if (expr instanceof FunctionCallExpression) {
      final FunctionCallExpression func = (FunctionCallExpression) expr;
      final String name = func.getFunctionName();
      if (("id".equalsIgnoreCase(name) || "elementid".equalsIgnoreCase(name)) && func.getArguments().size() == 1) {
        final Expression arg = func.getArguments().get(0);
        return arg instanceof VariableExpression && variable.equals(((VariableExpression) arg).getVariableName());
      }
    }
    return false;
  }

  /**
   * Extracts equality predicates of the form variable.property = value from a boolean expression.
   * Supports AND conjunctions and a conjunct NOT (variable.property &lt;&gt; value). Resolves dynamic expressions against the
   * current input result.
   */
  private void extractEqualityPredicates(final BooleanExpression expr,
      final Map<String, Object> predicates, final Result currentInputResult) {
    extractEqualityPredicates(expr, predicates, currentInputResult, null);
  }

  /**
   * What the equalities of a WHERE filter say about the input row: whether a value only the row can tell stands in one of them.
   */
  private static final class WhereEqualities {
    /** A predicate whose value the row decides was resolved, so the candidates it selects are not the same for every row. */
    boolean usedDependOnTheRow;
    /** Such a predicate stands in the filter, resolved or not: a row that leaves it unresolved says nothing about the next rows. */
    boolean anyDependsOnTheRow;
  }

  /**
   * @param rowDependence when not null, told what the predicates say about the input row
   */
  private void extractEqualityPredicates(final BooleanExpression expr,
      final Map<String, Object> predicates, final Result currentInputResult, final WhereEqualities rowDependence) {
    if (expr instanceof ComparisonExpression) {
      final ComparisonExpression comp = (ComparisonExpression) expr;
      if (comp.getOperator() != ComparisonExpression.Operator.EQUALS)
        return;

      extractEqualityOperands(comp.getLeft(), comp.getRight(), predicates, currentInputResult, rowDependence);
    } else if (expr instanceof LogicalExpression) {
      final LogicalExpression logical = (LogicalExpression) expr;
      if (logical.getOperator() == LogicalExpression.Operator.AND) {
        extractEqualityPredicates(logical.getLeft(), predicates, currentInputResult, rowDependence);
        extractEqualityPredicates(logical.getRight(), predicates, currentInputResult, rowDependence);
      } else if (logical.getOperator() == LogicalExpression.Operator.NOT) {
        // NOT (variable.property <> v) holds exactly where variable.property = v does, and is null with it where the property is
        // null: the same lookup, under the whereFilter that still decides every row (issue #12281). The optimizer's
        // AnchorSelector reads the same shape
        final ComparisonExpression inequality = logical.getNegatedInequality();
        if (inequality != null)
          extractEqualityOperands(inequality.getLeft(), inequality.getRight(), predicates, currentInputResult, rowDependence);
      }
    }
  }

  /** The lookup an equality of {@code left} and {@code right} gives the property of this step's variable it reads, on either side. */
  private void extractEqualityOperands(final Expression left, final Expression right, final Map<String, Object> predicates,
      final Result currentInputResult, final WhereEqualities rowDependence) {
    // Check for pattern: variable.property = <expression>
    String propertyName = null;
    Expression valueExpr = null;

    if (left instanceof PropertyAccessExpression) {
      final PropertyAccessExpression propAccess = (PropertyAccessExpression) left;
      if (variable.equals(propAccess.getVariableName())) {
        propertyName = propAccess.getPropertyName();
        valueExpr = right;
      }
    }
    // Also check reversed: <expression> = variable.property
    if (propertyName == null && right instanceof PropertyAccessExpression) {
      final PropertyAccessExpression propAccess = (PropertyAccessExpression) right;
      if (variable.equals(propAccess.getVariableName())) {
        propertyName = propAccess.getPropertyName();
        valueExpr = left;
      }
    }

    // A value whose second evaluation can differ (rand()) is not sought: the WHERE checks every candidate with a value of its
    // own, so a vertex sought with one draw was rejected by the next and the match kept about one row in ten for
    // a.k = toInteger(rand() * 10) (issue #12179). The scan evaluates it once per candidate, as the predicate is written
    if (propertyName != null && valueExpr != null && RowIndependentValues.isDeterministic(valueExpr)) {
      // Resolve the value expression. Literals and $parameters resolve without an input row; a
      // predicate referencing an unbound variable (e.g. a leading MATCH with no input row) cannot
      // be resolved and is skipped for index selection - the query then falls back to the full
      // scan + row-level whereFilter, which is always correct (issue #5107).
      final boolean dependsOnTheRow = rowDependence != null && !RowIndependentValues.isRowIndependent(valueExpr);
      if (dependsOnTheRow)
        rowDependence.anyDependsOnTheRow = true;
      try {
        final Object resolvedValue = evaluator.evaluate(valueExpr, currentInputResult, context);
        if (resolvedValue != null) {
          predicates.put(propertyName, resolvedValue);
          if (dependsOnTheRow)
            rowDependence.usedDependOnTheRow = true;
        }
      } catch (final Exception e) {
        // Unresolvable predicate value: skip it for index selection (correctness preserved by whereFilter).
      }
    }
  }

  /**
   * Checks if a vertex matches the property filters in the pattern.
   *
   * @param vertex vertex to check
   * @return true if matches or no properties specified
   */
  /**
   * Checks if a vertex has ALL labels specified in the pattern.
   * For single-label patterns, this is handled by type iteration.
   * For multi-label patterns (e.g., :A:B:C), checks type hierarchy.
   */
  private boolean matchesAllLabels(final Vertex vertex) {
    return matchesAllLabels(vertex, null);
  }

  private boolean matchesAllLabels(final Vertex vertex, final Result currentResult) {
    final List<String> labels = resolveEffectiveLabels(currentResult);
    // A single label was filtered by the type iterator, but not when the candidates were looked up by id (issue #12134)
    if (labels.size() <= 1 && idSeek == null && dynamicIdExpression == null)
      return true;
    return Labels.matches(vertex, labels, pattern.isLabelDisjunction());
  }

  /**
   * Checks all labels including single labels for bound variables.
   * Unlike matchesAllLabels, this doesn't skip the check for single-label patterns
   * because bound variables bypass the type-filtered iterator.
   */
  private boolean matchesAllLabelsBound(final Vertex vertex) {
    return matchesAllLabelsBound(vertex, null);
  }

  private boolean matchesAllLabelsBound(final Vertex vertex, final Result currentResult) {
    return Labels.matches(vertex, resolveEffectiveLabels(currentResult), pattern.isLabelDisjunction());
  }

  /**
   * Returns the effective labels for this pattern, combining static labels with the results of
   * evaluating any Cypher 25 dynamic {@code $(expression)} labels against the current binding.
   * A dynamic label expression may yield a string (single label) or a list/iterable of strings
   * (multiple labels, all required).
   */
  private List<String> resolveEffectiveLabels(final Result currentInputResult) {
    if (!pattern.hasDynamicLabels())
      return pattern.getLabels();
    return DynamicNodeLabels.resolveForMatch(pattern, currentInputResult, evaluator, context);
  }

  /**
   * Checks the inline property map, already resolved for the row by {@link InlineProperties#resolveAll}: a row-dependent
   * value resolved without an input row is null and therefore matches nothing, while a parameter still resolves from the
   * context alone, so a bare MATCH with no input row keeps binding (issue #4909).
   */
  private static boolean matchesProperties(final Vertex vertex, final Map<String, Object> rowProperties) {
    if (rowProperties == null)
      return true;
    for (final Map.Entry<String, Object> entry : rowProperties.entrySet())
      if (!InlineProperties.matchesProperty(vertex, entry.getKey(), entry.getValue()))
        return false;
    return true;
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    final String ind = getIndent(depth, indent);
    builder.append(ind);
    builder.append("+ MATCH NODE ");
    builder.append("(").append(variable);
    if (pattern.hasLabels()) {
      // ':' between the labels of a conjunction, '|' only for a disjunction: (n:N:A) used to print as (n:N|A).
      builder.append(":").append(String.join(pattern.isLabelDisjunction() ? "|" : ":", pattern.getLabels()));
    }
    builder.append(")");
    // The ID push-down is the single most consequential thing this step can do - it turns a full type scan (and,
    // when another MATCH NODE follows, the Cartesian product over it) into one lookupByRID - and until issue #6279
    // it was the one optimisation the plan did not name, so nothing but a stopwatch could tell whether it fired.
    // That is exactly what the resolution of issue #3216 asks a user to verify. Printed from the plan-time field
    // rather than recorded during execution, so EXPLAIN answers it without running the query; the dynamic form
    // (issue #3864) resolves per row and can only be named, not valued.
    if (idSeek != null)
      builder.append(" [id: ").append(describeIds()).append("]");
    else if (dynamicIdExpression != null)
      builder.append(" [id: per-row]");
    if (usedIndexName != null)
      builder.append(" [index: ").append(usedIndexName).append("]");
    if (usedPartitionBucket != null)
      builder.append(" [partition: ").append(usedPartitionBucket).append("]");
    if (whereFilter != null)
      builder.append(" [filter: ").append(whereFilter.getText()).append("]");
    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");
      // #9404: A SCAN THAT READ WITH ITS READ-AHEAD REDUCED BY THE QUERY HEAP BUDGET IS SLOWER FOR IT: SAY SO
      builder.append(ScanPressureReporter.describe(completedScansShrunkBatches.get()
          + (scanIterator != null ? scanIterator.getBudgetShrunkBatches() : 0L)));
    }
    return builder.toString();
  }

  /** The RIDs the ids resolve to in this execution, or the ids as written when none addresses a record. */
  private String describeIds() {
    final List<RID> rids;
    try {
      rids = IdSeekValues.resolve(idSeek, context);
    } catch (final IllegalArgumentException e) {
      // IN over a value that is not a list: the execution refuses it, the plan only names it
      return idSeek.toString();
    }
    if (rids.isEmpty())
      return idSeek.toString();
    final StringBuilder text = new StringBuilder();
    for (final RID rid : rids) {
      if (!text.isEmpty())
        text.append(", ");
      text.append(rid);
    }
    return text.toString();
  }

  private static String getIndent(final int depth, final int indent) {
    return "  ".repeat(Math.max(0, depth * indent));
  }
}
