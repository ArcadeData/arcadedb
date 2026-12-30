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
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GAVVertex;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.GraphViewPins;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.LinkedPatterns;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.executor.SelfLoops;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import com.arcadedb.graph.EdgeIdentitySet;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Execution step for matching relationship patterns.
 * Expands from source vertices to target vertices following relationship patterns.
 * <p>
 * Example: (a)-[r:KNOWS]->(b)
 * - Takes vertices bound to 'a' from previous step
 * - Follows KNOWS relationships in OUT direction
 * - Binds edges to 'r' and target vertices to 'b'
 */
public class MatchRelationshipStep extends AbstractExecutionStep {
  private final String sourceVariable;
  private final String relationshipVariable;
  private final String targetVariable;
  private final RelationshipPattern pattern;
  private final boolean whereReadsTarget; // the inline WHERE of the relationship may read the node this hop reaches (#15593)
  private final String pathVariable;
  private final NodePattern targetNodePattern;
  private final Set<String> boundVariableNames;
  /**
   * The variables the owning MATCH clause binds, and the whole of what Cypher's relationship uniqueness rule
   * ranges over: within one clause every relationship pattern binds a distinct edge, and an edge some earlier
   * clause bound - by a {@code WITH}, an {@code UNWIND}, a {@code CALL ... YIELD}, a {@code CREATE} - is not a
   * relationship of this clause's pattern and must not stop the pattern from matching it again (issue #7165).
   * <p>
   * Mandatory, and the planner passes the clause's live set: it keeps filling it while it plans the rest of the
   * clause, and it is complete and never touched again long before the first row is pulled. Stating the scope
   * this way round rather than as a list of names bound elsewhere is what keeps the rule decidable from the
   * clause alone - the excluding form needed every other clause to remember to declare what it binds, and the
   * one that forgot dropped every row without raising anything.
   */
  private final Set<String> clauseVariables;
  /**
   * The other half of the scope: every relationship variable the clause writes, including one an earlier
   * clause already bound and this clause merely names again. {@link #clauseVariables} deliberately omits
   * those, so without this a fresh relationship pattern could rebind the very edge a reused variable carries.
   * <p>
   * The two sets overlap - a relationship this clause binds itself is in both - and the checks below simply
   * walk each in turn rather than a deduplicated union. That is deliberate: the union cannot be precomputed,
   * because {@link #clauseVariables} is still being filled when this step is built, and computing it later
   * means a mutable cache for what is at most a second look at a handful of names.
   */
  private final Set<String> clauseRelationshipVariables;
  private final Direction directionOverride; // When non-null, overrides pattern.getDirection()
  /**
   * True when this hop is traversed against the direction it was WRITTEN in, which the plan builder does
   * whenever starting from the other end is cheaper: the bound-target reversal, and the restructuring of an IN
   * hop on a unidirectional edge type, which has no incoming links to follow.
   * <p>
   * Both of those swap {@code sourceVariable} and {@code targetVariable} relative to the pattern, and that swap
   * is invisible to everything except the named path: {@code nodes(p)} is defined to answer in the order the
   * nodes appear ALONG THE PATTERN, from its start to its end, so it must not follow the order the executor
   * happened to walk them in. Without this the same query returned {@code [129, 128]} or {@code [128, 129]}
   * depending only on whether a preceding {@code WITH} had bound the pattern's right-hand node (issue #7290).
   */
  private final boolean reversePathOrder;

  // GAV provider for CSR-accelerated fast path (null = not checked yet, resolved lazily)
  private volatile GraphTraversalProvider gavProvider;
  private volatile boolean gavProviderResolved = false;
  private volatile String gavProviderDebug = null;

  // Profiling: track fast path vs standard path usage (single-threaded access — one thread per step instance)
  private long fastPathCount = 0;
  private long standardPathCount = 0;
  private long gavPathCount = 0;
  private boolean gavUsed = false;

  /**
   * Creates a match relationship step with target node filtering and bound variable awareness.
   *
   * @param sourceVariable       variable name for source vertex
   * @param relationshipVariable variable name for relationship (can be null)
   * @param targetVariable       variable name for target vertex
   * @param pattern              relationship pattern to match
   * @param pathVariable         path variable name (e.g., p in p = (a)-[r]->(b)), can be null
   * @param targetNodePattern    target node pattern for label filtering (can be null)
   * @param boundVariableNames   the names the row already carries a vertex under when this hop runs, which
   *                             the hop identity-checks its target against: everything bound before this MATCH
   *                             plus everything the MATCH has bound so far, this hop's own included (#6311).
   *                             Can be null
   * @param context              command context
   */
  public MatchRelationshipStep(final String sourceVariable, final String relationshipVariable, final String targetVariable,
      final RelationshipPattern pattern, final String pathVariable, final NodePattern targetNodePattern,
      final Set<String> boundVariableNames, final Set<String> clauseVariables,
      final Set<String> clauseRelationshipVariables, final CommandContext context) {
    this(sourceVariable, relationshipVariable, targetVariable, pattern, pathVariable, targetNodePattern,
        boundVariableNames, clauseVariables, clauseRelationshipVariables, null, false, context);
  }

  /**
   * Creates a match relationship step with direction override.
   * Used when the plan builder reverses the traversal direction (e.g., when the target
   * is bound but the source is not, the plan starts from the bound target and reverses).
   */
  public MatchRelationshipStep(final String sourceVariable, final String relationshipVariable, final String targetVariable,
      final RelationshipPattern pattern, final String pathVariable, final NodePattern targetNodePattern,
      final Set<String> boundVariableNames, final Set<String> clauseVariables,
      final Set<String> clauseRelationshipVariables, final Direction directionOverride,
      final CommandContext context) {
    this(sourceVariable, relationshipVariable, targetVariable, pattern, pathVariable, targetNodePattern,
        boundVariableNames, clauseVariables, clauseRelationshipVariables, directionOverride, false, context);
  }

  /**
   * Creates a match relationship step that is traversed against the direction the pattern was written in.
   *
   * @param reversePathOrder true when {@code sourceVariable}/{@code targetVariable} are the pattern's RIGHT and
   *                         LEFT ends respectively, so a named path has to be assembled the other way round
   */
  public MatchRelationshipStep(final String sourceVariable, final String relationshipVariable, final String targetVariable,
      final RelationshipPattern pattern, final String pathVariable, final NodePattern targetNodePattern,
      final Set<String> boundVariableNames, final Set<String> clauseVariables,
      final Set<String> clauseRelationshipVariables, final Direction directionOverride,
      final boolean reversePathOrder, final CommandContext context) {
    super(context);
    this.sourceVariable = sourceVariable;
    this.relationshipVariable = relationshipVariable;
    this.targetVariable = targetVariable;
    this.pattern = pattern;
    this.whereReadsTarget = targetVariable != null && pattern.hasWhereExpression()
        && CypherReferencedVariables.freeOf(pattern.getWhereExpression()).referencesAny(Set.of(targetVariable));
    this.pathVariable = pathVariable;
    this.targetNodePattern = targetNodePattern;
    this.boundVariableNames = boundVariableNames;
    this.clauseVariables = clauseVariables;
    this.clauseRelationshipVariables = clauseRelationshipVariables;
    this.directionOverride = directionOverride;
    this.reversePathOrder = reversePathOrder;
  }

  /**
   * Checks whether at least one edge type in the pattern exists in the schema.
   * A relationship-type list is a disjunction ([:A|B] matches type A OR type B), so the match can
   * still produce results as long as one alternative is a declared type; undeclared alternatives are
   * simply ignored by the lower-level edge iterators. Only short-circuit when NONE of the types exist.
   */
  private boolean edgeTypesExistInSchema(final CommandContext context) {
    if (!pattern.hasTypes())
      return true; // No type filter means all edges match
    final var schema = context.getDatabase().getSchema();
    if (DatabaseLinks.hasLinks(schema))
      return true; // The type may be one of a linked database
    for (final String type : pattern.getTypes())
      if (schema.existsType(type))
        return true;
    return false;
  }

  /**
   * Checks whether the schema can still produce a target vertex satisfying the pattern's labels: a conjunction
   * needs every label, a disjunction only one of them (issue #6338).
   */
  private boolean targetLabelsExistInSchema(final CommandContext context) {
    return targetNodePattern == null || Labels.canMatchInSchema(context.getDatabase().getSchema(),
        targetNodePattern.getLabels(), targetNodePattern.isLabelDisjunction());
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious("MatchRelationshipStep requires a previous step");
    // A supernode expansion can produce millions of edges inside a single hasNext(): the command deadline is
    // tested per edge rather than between two batches (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);

    return new ResultSet() {
      private ResultSet prevResults = null;
      private Result lastResult = null;
      // The edge `lastResult` already binds the relationship variable to, resolved once per source row by
      // resolveRelationshipBinding(): the only definition of "bound" this step has (#12621)
      private Edge boundRelationshipEdge = null;
      private Iterator<Edge> currentEdges = null;
      private Iterator<Vertex> currentVertices = null;
      // GAV reference path: iterate int[] neighbor IDs directly, zero OLTP
      private int[] currentGavNeighborIds = null;
      private int currentGavNeighborIdx = 0;
      private GraphTraversalProvider currentGavProvider = null;
      // Short-circuit flag: checked lazily after first pull from predecessor
      // (predecessor might create the edge type via CREATE/FOREACH/MERGE)
      private Boolean schemaShortCircuit = null;
      private boolean useFastPath = false;
      private EdgeIdentitySet seenEdges = null;
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex = 0;
      private boolean finished = false;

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

        while (buffer.size() < n) {
          guard.check();
          // Process using GAV reference path, fast path, or standard path
          if (currentGavNeighborIds != null && currentGavNeighborIdx < currentGavNeighborIds.length) {
            processGavReferencePath(n);
          } else if (useFastPath && currentVertices != null && currentVertices.hasNext()) {
            processFastPath(n);
          } else if (!useFastPath && currentEdges != null && currentEdges.hasNext()) {
            processStandardPath(n);
          } else {
            final long begin;
            if (context.isProfiling()) {
              begin = System.nanoTime();
              if (cost < 0)
                cost = 0;
            } else
              begin = 0;
            try {
              // Initialize prevResults on first call
              if (prevResults == null)
                prevResults = prev.syncPull(context, nRecords);

              // Get next source vertex from previous step
              if (!prevResults.hasNext()) {
                finished = true;
                break;
              }

              // Lazy schema short-circuit: check AFTER first pull from predecessor
              // so that upstream CREATE/FOREACH/MERGE steps have a chance to create types.
              // prevResults.hasNext() triggers the lazy pull chain, executing predecessor steps.
              if (schemaShortCircuit == null)
                schemaShortCircuit = !edgeTypesExistInSchema(context) || !targetLabelsExistInSchema(context);
              if (schemaShortCircuit) {
                finished = true;
                break;
              }

              lastResult = prevResults.next();
              // A target an earlier clause bound to null (an OPTIONAL MATCH that found nothing) or to a value that is not a
              // node (a link or a string a WITH projected) is bound, and no vertex is it: the row has no source for this hop
              // (#12728, #13534)
              final Object sourceObj = isUnmatchableBoundTarget(lastResult) ? null : lastResult.getProperty(sourceVariable);

              // Resolve source: accept both GAVVertex and Vertex
              int sourceNodeId = -1;
              Vertex sourceVertex = null;
              GAVVertex sourceGavVertex = null;
              if (sourceObj instanceof GAVVertex gavVertex) {
                sourceGavVertex = gavVertex;
                sourceNodeId = gavVertex.getNodeId();
                // Don't resolve to Vertex yet — only resolve if we can't use GAV fast path
              } else if (sourceObj instanceof Vertex)
                sourceVertex = (Vertex) sourceObj;

              // A relationship variable an earlier clause bound to no edge (null, as an OPTIONAL MATCH that found nothing
              // leaves it) matches no edge from this source either (#12621)
              if ((sourceVertex != null || sourceNodeId >= 0) && resolveRelationshipBinding(lastResult)) {

                // Determine if we can use fast path for this vertex
                useFastPath = canUseFastPath(lastResult);

                if (useFastPath) {
                  // Try GAV reference path first (zero OLTP): use int nodeIds throughout
                  final GraphTraversalProvider gavProvider = resolveGavProvider(
                      pattern.hasTypes() ? pattern.getTypes().toArray(new String[0]) : null);
                  if (gavProvider != null && sourceNodeId < 0 && sourceVertex != null)
                    sourceNodeId = gavProvider.getNodeId(sourceVertex.getIdentity());
                  else if (gavProvider != null && sourceGavVertex != null)
                    // the id is the provider's only when the vertex was read off it (issue #10415)
                    sourceNodeId = GAVVertex.nodeIdIn(sourceGavVertex, gavProvider);

                  if (gavProvider != null && sourceNodeId >= 0) {
                    // GAV reference path: produce GAVVertex, skip all lookupByRID
                    final Direction dir = getEffectiveDirection();
                    final String[] types = pattern.hasTypes() ? pattern.getTypes().toArray(new String[0]) : null;
                    int[] neighborIds = gavProvider.getNeighborIds(sourceNodeId, dir.toArcadeDirection(), types);
                    if (dir == Direction.BOTH)
                      neighborIds = SelfLoops.deduplicate(neighborIds, sourceNodeId);
                    currentGavNeighborIds = neighborIds;
                    currentGavNeighborIdx = 0;
                    currentGavProvider = gavProvider;
                    gavUsed = true;
                    currentVertices = null;
                    currentEdges = null;
                    seenEdges = null;
                  } else if (getBoundTargetRID(lastResult) == null || !(sourceObj instanceof VertexInternal)) {
                    // Regular fast path: load vertices via getVertices()
                    if (sourceVertex == null)
                      sourceVertex = (Vertex) sourceObj;
                    currentVertices = getVertices(sourceVertex);
                    currentGavNeighborIds = null;
                    currentEdges = null;
                    seenEdges = null;
                  } else
                    // A bound target is reached over the edges joining the pair, read off the shorter of the two
                    // edge lists (issue #11699): the neighbour walk would read every neighbour of the source
                    useFastPath = false;
                }
                if (!useFastPath) {
                  // Standard path: load edges (needs full Vertex)
                  if (sourceVertex == null)
                    sourceVertex = (Vertex) sourceObj;
                  currentEdges = getEdges(sourceVertex, lastResult, boundRelationshipEdge);
                  currentVertices = null;
                  currentGavNeighborIds = null;
                  seenEdges = getEffectiveDirection() == Direction.BOTH ? new EdgeIdentitySet() : null;
                }
              } else {
                // Source is not a vertex, skip
                currentEdges = null;
                currentVertices = null;
                seenEdges = null;
                useFastPath = false;
              }
            } finally {
              if (context.isProfiling())
                cost += System.nanoTime() - begin;
            }
          }
        }
      }

      /**
       * Resolves, once per source row, what the row already binds the relationship variable to, and answers whether the hop
       * can match any edge from this source at all. The row holding the NAME is what makes the variable bound, never its value
       * and never the plan-time {@code boundVariableNames}: that set also lists the name this hop is about to bind, and it is
       * empty for a body seeded directly from an outer row (EXISTS/COUNT/COLLECT with no leading WITH, #5696). Bound to an
       * edge, the hop is constrained to that edge ({@code boundRelationshipEdge}); bound to anything else - null, as an
       * OPTIONAL MATCH that found nothing leaves it - it matches nothing (#12621). An internal name is never bound by an
       * earlier clause, so a non-edge value under one (a GAV edge reference) leaves the hop free.
       */
      private boolean resolveRelationshipBinding(final Result row) {
        boundRelationshipEdge = null;
        if (relationshipVariable == null || relationshipVariable.isEmpty() || !row.hasProperty(relationshipVariable))
          return true;
        if (row.getProperty(relationshipVariable) instanceof Edge edge) {
          boundRelationshipEdge = edge;
          return true;
        }
        return relationshipVariable.startsWith("  ");
      }

      /**
       * GAV reference path: iterate int[] neighbor IDs, produce GAVVertex per result.
       * Zero OLTP vertex loading — label check via bucket ID, property access via column store.
       */
      private void processGavReferencePath(final int n) {
        final Database db = context.getDatabase();
        while (currentGavNeighborIdx < currentGavNeighborIds.length && buffer.size() < n) {
          guard.check();
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (context.isProfiling())
              rowCount++;

            final int neighborId = currentGavNeighborIds[currentGavNeighborIdx++];
            final RID targetRid = currentGavProvider.getRID(neighborId);
            if (targetRid == null)
              continue;

            // Label filter via bucket ID (no vertex load): the record's type is what the labels are tested
            // against, so the whole label list is honoured here exactly as it is on the loaded-vertex paths.
            if (targetNodePattern != null && targetNodePattern.hasLabels()
                && !Labels.matches(db.getSchema().getTypeByBucketId(targetRid.getBucketId()),
                targetNodePattern.getLabels(), targetNodePattern.isLabelDisjunction()))
              continue;

            // Bound variable identity check (no vertex load)
            // Compare bucket+offset only — RIDs from GAV may lack the database reference
            if (boundVariableNames != null && boundVariableNames.contains(targetVariable)) {
              final Object boundValue = lastResult.getProperty(targetVariable);
              final RID boundRid;
              if (boundValue instanceof Vertex)
                boundRid = ((Vertex) boundValue).getIdentity();
              else
                boundRid = null;
              if (boundRid != null
                  && (boundRid.getBucketId() != targetRid.getBucketId() || boundRid.getPosition() != targetRid.getPosition()))
                continue;
            }

            // Inline property map: the properties live on the record, not in the view, so the vertex is loaded - last, and
            // only when the pattern carries a map (#8991). A record deleted since the view was built is skipped.
            if (targetNodePattern != null && targetNodePattern.hasProperties()) {
              try {
                if (!matchesTargetProperties(db.lookupByRID(targetRid, true).asVertex(), lastResult))
                  continue;
              } catch (final RecordNotFoundException e) {
                continue;
              }
            }

            // Create result with GAVVertex (no OLTP load)
            final ResultInternal result = ResultInternal.copyBindings(lastResult, 2);
            result.setProperty(targetVariable,
                new GAVVertex(targetRid, neighborId, currentGavProvider, db));

            buffer.add(result);
            if (context.isProfiling())
              gavPathCount++;
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
        // Exhausted — clear state so the outer loop fetches the next source
        if (currentGavNeighborIdx >= currentGavNeighborIds.length)
          currentGavNeighborIds = null;
      }

      private void processFastPath(final int n) {
        while (currentVertices.hasNext() && buffer.size() < n) {
          guard.check();
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (context.isProfiling())
              rowCount++;

            final Vertex targetVertex = currentVertices.next();

            // Filter by target node label if specified in the pattern
            if (targetNodePattern != null && targetNodePattern.hasLabels()) {
              if (!matchesTargetLabel(targetVertex)) {
                continue;
              }
            }

            // Filter by target node properties if specified in the pattern
            if (targetNodePattern != null && targetNodePattern.hasProperties()) {
              if (!matchesTargetProperties(targetVertex, lastResult))
                continue;
            }

            // If the target variable is already bound from a previous step,
            // verify the traversed vertex matches the bound value (identity check)
            if (boundVariableNames != null && boundVariableNames.contains(targetVariable)) {
              final Object boundValue = lastResult.getProperty(targetVariable);
              if (boundValue instanceof Vertex) {
                if (!((Vertex) boundValue).getIdentity().equals(targetVertex.getIdentity())) {
                  continue;
                }
              }
            }

            // Create result with target vertex (no edge binding in fast path)
            final ResultInternal result = ResultInternal.copyBindings(lastResult, 2);

            // Add target vertex binding
            result.setProperty(targetVariable, targetVertex);

            buffer.add(result);
            if (context.isProfiling())
              fastPathCount++;
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
      }

      private void processStandardPath(final int n) {
        // Pre-populate once per source vertex; matchesEdgeWhereExpression only updates the edge binding per iteration
        final ResultInternal whereEvalResult;
        if (pattern.hasWhereExpression()) {
          whereEvalResult = new ResultInternal();
          for (final String prop : lastResult.getPropertyNames())
            whereEvalResult.setProperty(prop, lastResult.getProperty(prop));
        } else
          whereEvalResult = null;
        final boolean bindsFarNode = whereReadsTarget && !lastResult.hasProperty(targetVariable);

        // The pre-bound relationship edge (if any) is `boundRelationshipEdge`, resolved once per source row in
        // fetchMore() by resolveRelationshipBinding()
        while (currentEdges.hasNext() && buffer.size() < n) {
          guard.check();
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (context.isProfiling())
              rowCount++;

            final Edge edge = currentEdges.next();

            // For undirected patterns, deduplicate self-loop edges
            // (self-loops appear twice: once as OUT, once as IN)
            if (seenEdges != null && !seenEdges.add(edge.getIdentity()))
              continue;

            final Vertex source = lastResult.getProperty(sourceVariable);
            if (targetNodePattern != null && !LinkedPatterns.canReach(context.getDatabase(), edge, source,
                getEffectiveDirection().toArcadeDirection(), targetNodePattern.getLabels(), targetNodePattern.isLabelDisjunction()))
              continue;
            final Vertex targetVertex = getTargetVertex(edge, source);

            // Filter by edge type if specified
            if (pattern.hasTypes() && !matchesEdgeType(edge))
              continue;

            // Filter by inline relationship properties if specified
            if (pattern.hasProperties() && !matchesEdgeProperties(edge, lastResult))
              continue;

            // Filter by inline WHERE predicate on the relationship (e.g., [r:KNOWS WHERE r.since < 2019])
            if (whereEvalResult != null) {
              if (bindsFarNode)
                whereEvalResult.setProperty(targetVariable, targetVertex);
              if (!matchesEdgeWhereExpression(edge, whereEvalResult))
                continue;
            }

            // Relationship uniqueness: Cypher requires each relationship in a pattern
            // to be matched to a distinct edge (no edge traversed twice)
            if (isEdgeAlreadyUsed(lastResult, edge))
              continue;

            // Filter by target node label if specified in the pattern
            if (targetNodePattern != null && targetNodePattern.hasLabels()) {
              if (!matchesTargetLabel(targetVertex)) {
                continue;
              }
            }

            // Filter by target node properties if specified in the pattern
            if (targetNodePattern != null && targetNodePattern.hasProperties()) {
              if (!matchesTargetProperties(targetVertex, lastResult))
                continue;
            }

            // If the relationship variable is already bound from a previous step, verify the traversed
            // edge matches the bound value (identity check)
            if (boundRelationshipEdge != null && !LightEdgeRID.isSameEdge(boundRelationshipEdge.getIdentity(), edge.getIdentity()))
              continue;

            // If the target variable is already bound from a previous step,
            // verify the traversed vertex matches the bound value (identity check)
            if (boundVariableNames != null && boundVariableNames.contains(targetVariable)) {
              final Object boundValue = lastResult.getProperty(targetVariable);
              if (boundValue instanceof Vertex) {
                if (!((Vertex) boundValue).getIdentity().equals(targetVertex.getIdentity())) {
                  continue;
                }
              }
            }

            // Create result with edge and target vertex
            final ResultInternal result = ResultInternal.copyBindings(lastResult, 2);

            // Add relationship binding if variable is specified
            if (relationshipVariable != null && !relationshipVariable.isEmpty()) {
              result.setProperty(relationshipVariable, edge);
            }

            // Add target vertex binding
            result.setProperty(targetVariable, targetVertex);

            // Add path binding if path variable is specified (e.g., p = (a)-[r]->(b))
            if (pathVariable != null && !pathVariable.isEmpty()) {
              // A named path is assembled in PATTERN order, which is the traversal order only when this hop is
              // walked the way it was written. On a reversed hop the two ends swap: the vertex this hop reached
              // is the pattern's LEFT end and the one it started from is the pattern's RIGHT end, so the path
              // still grows left to right and nodes(p) still answers from the start of the pattern (#7290).
              final Vertex patternLeftEnd = reversePathOrder ? targetVertex : (Vertex) lastResult.getProperty(sourceVariable);
              final Vertex patternRightEnd = reversePathOrder ? (Vertex) lastResult.getProperty(sourceVariable) : targetVertex;

              // Check if there's an existing path from a previous hop to extend
              final Object existingPath = lastResult.getProperty(pathVariable);
              final TraversalPath path;
              if (existingPath instanceof TraversalPath && reversePathOrder)
                // A chain walked back to front: this hop goes in front of what the later ones of the pattern built (issue #15819)
                path = new TraversalPath(new TraversalPath(new TraversalPath(patternLeftEnd), edge, patternRightEnd), (TraversalPath) existingPath);
              else if (existingPath instanceof TraversalPath)
                // Extend existing path (multi-hop pattern)
                path = new TraversalPath((TraversalPath) existingPath, edge, patternRightEnd);
              else {
                // Create new path starting from the pattern's left-hand node
                path = new TraversalPath(patternLeftEnd);
                path.addStep(edge, patternRightEnd);
              }
              result.setProperty(pathVariable, path);
            }

            buffer.add(result);
            if (context.isProfiling())
              standardPathCount++;
          } catch (final RecordNotFoundException e) {
            // Ghost edge: a dangling segment pointer to a missing edge/target record (e.g. left by an
            // HA resync or a rolled-back transaction). Skip it and move on to the next edge.
            GhostEdgeReporter.reportSkipped(e);
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
      }

      @Override
      public void close() {
        MatchRelationshipStep.this.close();
      }
    };
  }

  /**
   * Determines if we can use the fast path (skip loading edge objects, use vertex-only traversal).
   * <p>
   * Philosophy: fast path (and GAV/CSR acceleration) is the DEFAULT. We only fall back to
   * standard edge-loading when there is a hard structural reason that requires edge objects.
   * This ensures GAV is used for all common patterns: aggregations, GROUP BY, ORDER BY,
   * WHERE on vertices, OPTIONAL MATCH, WITH, etc.
   * <p>
   * Hard blockers (edge objects are required):
   * <ol>
   *   <li>User-visible edge variable (e.g., [r:TYPE]) — the query references the edge object</li>
   *   <li>Edge property filter (e.g., [{weight: 5}]) — GAV has no edge property data</li>
   *   <li>Path variable (e.g., p = ...) — paths need edge objects for reconstruction</li>
   *   <li>Pre-bound edge variable — identity check requires the edge object</li>
   *   <li>Edge uniqueness — other edges in result require deduplication via edge identity</li>
   *   <li>Multi-hop relationship variable — internal anonymous vars (e.g., "  rel0") signal
   *       that cross-hop edge uniqueness checking is needed</li>
   * </ol>
   * <p>
   * Note: BOTH direction is allowed on the fast path. Self-loop deduplication (a self-loop
   * edge appears once in OUT and once in IN) is handled in {@link #getVertices(Vertex)}
   * by halving self-loop entries in the neighbor array.
   * <p>
   * The plan builder cooperates: for single-hop anonymous patterns it passes null as the
   * relationship variable (enabling fast path), while for multi-hop patterns it generates
   * internal anonymous variables that trigger condition 6, preserving correctness.
   */
  private boolean canUseFastPath(final Result result) {
    // 1. Any relationship variable (user-visible or internal anonymous) — either the query
    //    references the edge object, or the plan builder needs edge identity for cross-hop
    //    uniqueness checking in multi-hop patterns
    if (relationshipVariable != null && !relationshipVariable.isEmpty())
      return false;

    // 2. Edge property filter or inline WHERE — GAV doesn't store edge properties
    if (pattern.hasProperties() || pattern.hasWhereExpression())
      return false;

    // 3. Path variable — path reconstruction needs edge objects
    if (pathVariable != null && !pathVariable.isEmpty())
      return false;

    // 4. Edge uniqueness — other hops in the same MATCH already produced edges
    //    whose type overlaps with this hop's types. Disjoint-type edges are
    //    always distinct, so they don't block the fast path.
    if (resultContainsOverlappingEdges(result))
      return false;

    return true;
  }

  /**
   * Checks if the result contains edges whose type overlaps with the current hop's edge types. Only the
   * variables of the owning MATCH clause are examined - see {@link #clauseVariables}.
   * <p>
   * Cypher's relationship uniqueness constraint requires that each relationship in a MATCH clause
   * matches a distinct edge. However, edges of different types are <i>always</i> distinct — an edge
   * has exactly one type, so if the current hop only matches type A and the existing edges in the
   * result are all type B, there is no uniqueness conflict. This allows hops with disjoint types
   * to use the fast path (and GAV/CSR) even when prior hops in the same pattern needed edge tracking.
   * <p>
   * Polymorphic: an existing edge of type {@code T} overlaps with the current hop's types
   * {@code {T1, T2, ...}} when {@code T.instanceOf(Ti)} for any {@code Ti} (i.e., the current
   * pattern can still produce that same edge through sub-type matching).
   */
  @SuppressWarnings("unchecked")
  private boolean resultContainsOverlappingEdges(final Result result) {
    // Current hop's edge types (null = untyped, matches all)
    final List<String> currentTypes = pattern.hasTypes() ? pattern.getTypes() : null;

    return resultContainsOverlappingEdges(result, currentTypes, clauseVariables)
        || resultContainsOverlappingEdges(result, currentTypes, clauseRelationshipVariables);
  }

  @SuppressWarnings("unchecked")
  private boolean resultContainsOverlappingEdges(final Result result, final List<String> currentTypes,
      final Set<String> scope) {
    for (final String prop : scope) {
      // Skip the current relationship variable if it's being rebound
      if (prop.equals(relationshipVariable))
        continue;
      final Object val = result.getProperty(prop);
      if (val instanceof Edge) {
        if (currentTypes == null || edgeTypeMatchesAny((Edge) val, currentTypes))
          return true;
      }
      if (val instanceof TraversalPath)
        return true; // paths may contain any edge type — conservative
      if (val instanceof List) {
        for (final Object item : (List<Object>) val)
          if (item instanceof Edge) {
            if (currentTypes == null || edgeTypeMatchesAny((Edge) item, currentTypes))
              return true;
          }
      }
    }
    return false;
  }

  private static boolean edgeTypeMatchesAny(final Edge edge, final List<String> types) {
    final var edgeType = edge.getType();
    for (final String t : types)
      if (edgeType.instanceOf(t))
        return true;
    return false;
  }

  /**
   * Returns the effective direction, using the override if set, otherwise the pattern direction.
   */
  private Direction getEffectiveDirection() {
    return directionOverride != null ? directionOverride : pattern.getDirection();
  }

  /**
   * Gets edges from a vertex based on the relationship pattern.
   */
  private Iterator<Edge> getEdges(final Vertex vertex, final Result lastResult, final Edge boundEdge) {
    final Direction direction = getEffectiveDirection();

    // A relationship an earlier clause bound is the only edge the hop can match: it is checked from here on as any edge of the
    // source's list is, instead of walking every edge of the source to find it (issue #14347). Only an edge with a record of its
    // own, whose presence the bucket answers without reading it: one deleted since it was bound left the source's list too
    if (boundEdge != null && boundEdge.getIdentity().getPosition() >= 0)
      return leavesFrom(boundEdge, vertex.getIdentity(), direction) && context.getDatabase().existsRecord(boundEdge.getIdentity()) ?
          List.of(boundEdge).iterator() :
          Collections.emptyIterator();

    final String[] types = pattern.hasTypes() ?
        pattern.getTypes().toArray(new String[0]) :
        null;

    // When the far end of the hop is already pinned - the shape every "is A linked to B" guard has,
    // for instance the NOT EXISTS a loader wraps around each insert - the edge list can be filtered on
    // the neighbour pointer held in the segment. Without this the step materialises every edge of the
    // source and only rejects it at the bound-target check below, which on a super-node means hundreds
    // of thousands of record loads to answer a question about one edge. The engine reads the pair off
    // whichever end has the shorter edge list, so a hub source costs the degree of the target (issue #11699).
    // Over an edge type declared unidirectional, which stores no incoming side, the edges are looked for from
    // the end that stores them (issue #8625).
    final RID boundTarget = getBoundTargetRID(lastResult);
    if (boundTarget != null && vertex instanceof VertexInternal internalVertex) {
      if (IncomingEdgeLookup.isIncomingSideMissing(context.getDatabase().getSchema(), direction.toArcadeDirection(), types))
        return IncomingEdgeLookup.getEdgesConnectedTo(internalVertex, direction.toArcadeDirection(), boundTarget, types);
      return ((DatabaseInternal) context.getDatabase()).getGraphEngine()
          .getEdgesConnectedTo(internalVertex, direction.toArcadeDirection(), boundTarget, types);
    }

    // The incoming side of an edge type declared unidirectional is stored by no vertex: the query's lookup answers it
    // (issue #8625)
    if (IncomingEdgeLookup.isNeeded(context, context.getDatabase(), direction.toArcadeDirection(), types))
      return IncomingEdgeLookup.getEdges(context, vertex, direction.toArcadeDirection(), types);

    // A relationship nothing reads - the anonymous one a multi-hop pattern binds under an internal name only so the
    // later hops can check uniqueness - is followed on the endpoints its edge-list entry holds, without loading its
    // record (issue #8537). A user variable, a path, or an inline predicate on the relationship all read it.
    if (isRelationshipUnread(lastResult) && vertex instanceof VertexInternal internalVertex)
      return ((DatabaseInternal) context.getDatabase()).getGraphEngine()
          .getEdgesKnowingEndpoints(internalVertex, direction.toArcadeDirection(), types);

    if (types == null || types.length == 0) {
      return vertex.getEdges(direction.toArcadeDirection()).iterator();
    } else {
      return vertex.getEdges(direction.toArcadeDirection(), types).iterator();
    }
  }

  /** Whether {@code edge} is one the source's edge list holds in {@code direction}: an edge out of it, into it, or either. */
  private static boolean leavesFrom(final Edge edge, final RID source, final Direction direction) {
    return switch (direction) {
      case OUT -> edge.getOut().equals(source);
      case IN -> edge.getIn().equals(source);
      default -> edge.getOut().equals(source) || edge.getIn().equals(source);
    };
  }

  /**
   * True when the edges this step walks are never read, only told apart: the relationship is anonymous or bound
   * under an internal name, no path is built from it, it carries no inline property map or WHERE, and it is not
   * pinned by an earlier binding.
   */
  private boolean isRelationshipUnread(final Result lastResult) {
    if (relationshipVariable != null && !relationshipVariable.isEmpty()
        && (!relationshipVariable.startsWith("  ") || lastResult.hasProperty(relationshipVariable)))
      return false;
    return (pathVariable == null || pathVariable.isEmpty()) && !pattern.hasProperties() && !pattern.hasWhereExpression();
  }

  /**
   * Returns the RID the target variable is already pinned to, or {@code null} when it is still free.
   * <p>
   * Deliberately accepts exactly what the bound-target identity check in {@code processStandardPath}
   * accepts, so pre-filtering the edge list can never drop a row that check would have kept.
   */
  private RID getBoundTargetRID(final Result lastResult) {
    if (lastResult == null || boundVariableNames == null || !boundVariableNames.contains(targetVariable))
      return null;
    final Object boundValue = lastResult.getProperty(targetVariable);
    return boundValue instanceof Vertex boundVertex ? boundVertex.getIdentity() : null;
  }

  /**
   * Whether the target variable is bound by an earlier clause to something no vertex can be: null, as an OPTIONAL MATCH that found
   * nothing leaves it (#12728), or a value that is not a node, such as a link or a string a WITH projected (#13534). Either way the
   * hop matches nothing for the row, as a bare {@code (m)} over the same binding does ({@link BoundNodeCheckStep}). The plan-time
   * name set also holds the names this MATCH is about to bind, so the row must hold the name for it to count. Asked once per
   * source row, so the walk of the edges never pays for it.
   */
  private boolean isUnmatchableBoundTarget(final Result lastResult) {
    if (boundVariableNames == null || !boundVariableNames.contains(targetVariable))
      return false;
    return BoundNodeCheckStep.isUnmatchableNodeBinding(lastResult, targetVariable, lastResult.getProperty(targetVariable));
  }

  /**
   * Gets vertices directly from a vertex based on the relationship pattern.
   * This is an optimized path that skips loading edge objects.
   * When a GAV provider covers the required edge types, uses CSR arrays for O(1) neighbor lookup.
   */
  private Iterator<Vertex> getVertices(final Vertex vertex) {
    final Direction direction = getEffectiveDirection();
    final String[] types = pattern.hasTypes() ?
        pattern.getTypes().toArray(new String[0]) :
        null;

    // Try GAV-accelerated lookup (lazy resolution, cached)
    final GraphTraversalProvider provider = resolveGavProvider(types);
    if (provider != null) {
      final int nodeId = provider.getNodeId(vertex.getIdentity());
      if (nodeId >= 0) {
        gavUsed = true;
        int[] neighborIds = provider.getNeighborIds(nodeId, direction.toArcadeDirection(), types);

        // For BOTH direction, deduplicate self-loop entries: each self-loop edge
        // appears once in the forward and once in the backward neighbor list,
        // doubling it in the merged result. Keep only half the self-loop entries.
        if (direction == Direction.BOTH)
          neighborIds = SelfLoops.deduplicate(neighborIds, nodeId);

        final int[] neighbors = neighborIds;
        return new Iterator<>() {
          private int idx = 0;

          @Override
          public boolean hasNext() {
            return idx < neighbors.length;
          }

          @Override
          public Vertex next() {
            if (!hasNext())
              throw new NoSuchElementException();
            final int neighborId = neighbors[idx++];
            final RID rid = provider.getRID(neighborId);
            gavPathCount++;
            return new GAVVertex(rid, neighborId, provider, context.getDatabase());
          }
        };
      }
    }

    final Iterator<Vertex> it;
    if (targetNodePattern != null && targetNodePattern.hasLabels() && DatabaseLinks.hasLinks(context.getDatabase()))
      it = LinkedPatterns.neighbours(context, vertex, direction.toArcadeDirection(), types, targetNodePattern.getLabels(),
          targetNodePattern.isLabelDisjunction());
    else if (IncomingEdgeLookup.isNeeded(context, context.getDatabase(), direction.toArcadeDirection(), types))
      it = IncomingEdgeLookup.getVertices(context, vertex, direction.toArcadeDirection(), types);
    else if (types == null || types.length == 0)
      it = vertex.getVertices(direction.toArcadeDirection()).iterator();
    else
      it = vertex.getVertices(direction.toArcadeDirection(), types).iterator();

    // For BOTH direction, deduplicate self-loop vertices: the OLTP iterator
    // concatenates OUT and IN edge iterators, so self-loops yield the source
    // vertex twice. Skip every other occurrence of the source vertex.
    // This is semantically equivalent to the CSR path's SelfLoops.deduplicate(),
    // which removes selfLoopCount/2 entries from the neighbor array — both rely
    // on the invariant that each self-loop produces exactly 2 entries.
    //
    // Structural invariant: ArcadeDB stores each edge in exactly two edge lists
    // (one OUT, one IN) — see GraphEngine.getVertices() BOTH case which concatenates
    // outEdges.vertexIterator() + inEdges.vertexIterator(). A self-loop edge (src==tgt)
    // therefore appears once in each list, producing exactly 2 entries in the merged
    // iterator. This invariant holds as long as the storage model uses separate
    // per-direction edge linked lists (EdgeLinkedList).
    if (direction == Direction.BOTH) {
      final RID sourceRid = vertex.getIdentity();
      return new Iterator<>() {
        private Vertex nextVertex = null;
        private int selfLoopSeen = 0;

        @Override
        public boolean hasNext() {
          if (nextVertex != null)
            return true;
          while (it.hasNext()) {
            final Vertex v = it.next();
            if (v.getIdentity().equals(sourceRid)) {
              selfLoopSeen++;
              if (selfLoopSeen % 2 == 0)
                continue; // skip every other self-loop occurrence
            }
            nextVertex = v;
            return true;
          }
          return false;
        }

        @Override
        public Vertex next() {
          if (!hasNext())
            throw new NoSuchElementException();
          final Vertex v = nextVertex;
          nextVertex = null;
          return v;
        }
      };
    }
    return it;
  }

  /**
   * Lazily resolves a GAV provider that covers the required edge types.
   * Result is cached for the lifetime of this step.
   * <p>
   * Note: concurrent threads may both enter the {@code !gavProviderResolved} branch and call
   * {@code findProvider()} redundantly. This is intentional — the result is idempotent and a
   * full {@code synchronized} block would add contention on the hot path for no correctness gain.
   */
  private GraphTraversalProvider resolveGavProvider(final String[] edgeTypes) {
    if (!gavProviderResolved) {
      final Database db = context.getDatabase();
      // Pinned for the statement: every row of this step, and every operator the rows go on to, reads one snapshot (issue #10415)
      final GraphTraversalProvider resolved =
          GraphViewPins.withholdsNodes(context) ? null : GraphTraversalProviderRegistry.findProvider(context, edgeTypes);
      if (resolved == null && context.isProfiling()) {
        final List<GraphTraversalProvider> allProviders = GraphTraversalProviderRegistry.getProviders(db);
        gavProviderDebug = "db=" + db.getClass().getSimpleName() + ", providers=" + allProviders.size();
        if (!allProviders.isEmpty())
          gavProviderDebug += " [ready=" + allProviders.stream().filter(GraphTraversalProvider::isReady).count()
              + ", edgeTypes=" + Arrays.toString(edgeTypes) + "]";
      }
      // Assign provider before setting resolved flag to prevent another thread from seeing
      // resolved=true with gavProvider still null
      gavProvider = resolved;
      gavProviderResolved = true;
    }
    return gavProvider;
  }

  /**
   * Gets the target vertex from an edge based on direction.
   * Optimized to avoid loading both vertices when direction is known.
   */
  private Vertex getTargetVertex(final Edge edge, final Vertex sourceVertex) {
    final Direction direction = getEffectiveDirection();
    // Optimize for directional patterns - only load the target vertex
    if (direction == Direction.OUT) {
      return edge.getInVertex();
    } else if (direction == Direction.IN) {
      return edge.getOutVertex();
    } else {
      // BOTH direction - compare the endpoint RIDs, which an edge walked from an edge list answers without loading
      // its record (issue #8537), and resolve only the far end
      return edge.getOut().equals(sourceVertex.getIdentity()) ? edge.getInVertex() : edge.getOutVertex();
    }
  }

  /**
   * Checks a target vertex against the label constraints of the target node pattern, with the same meaning
   * {@link com.arcadedb.query.opencypher.executor.steps.MatchNodeStep} gives them when the node is the pattern
   * anchor: a disjunction {@code (n:A|B)} accepts any of the labels, a conjunction {@code (n:A:B)} requires all of
   * them (issue #6338).
   */
  private boolean matchesTargetLabel(final Vertex vertex) {
    return targetNodePattern == null
        || Labels.matches(vertex, targetNodePattern.getLabels(), targetNodePattern.isLabelDisjunction());
  }

  /** Checks if the target vertex satisfies the inline property map; dynamic values are resolved against currentResult. */
  private boolean matchesTargetProperties(final Vertex vertex, final Result currentResult) {
    return targetNodePattern == null
        || InlineProperties.matches(vertex, targetNodePattern.getProperties(), currentResult, context);
  }

  /**
   * Checks if an edge is already bound by another relationship pattern of the same MATCH clause.
   * Enforces Cypher's relationship uniqueness constraint, which is scoped to one clause - see
   * {@link #clauseVariables}.
   * Checks both Edge-typed properties and edges inside TraversalPaths.
   */
  @SuppressWarnings("unchecked")
  private boolean isEdgeAlreadyUsed(final Result result, final Edge edge) {
    return isEdgeAlreadyUsed(result, edge.getIdentity(), clauseVariables)
        || isEdgeAlreadyUsed(result, edge.getIdentity(), clauseRelationshipVariables);
  }

  @SuppressWarnings("unchecked")
  private boolean isEdgeAlreadyUsed(final Result result, final RID edgeRid, final Set<String> scope) {
    for (final String prop : scope) {
      // Skip the current relationship variable: it holds a bound value from a previous
      // step that we're about to overwrite, not a different relationship in the pattern
      if (prop.equals(relationshipVariable))
        continue;
      final Object val = result.getProperty(prop);
      if (val instanceof Edge && LightEdgeRID.isSameEdge(((Edge) val).getIdentity(), edgeRid))
        return true;
      if (val instanceof TraversalPath) {
        for (final Edge pathEdge : ((TraversalPath) val).getEdges())
          if (LightEdgeRID.isSameEdge(pathEdge.getIdentity(), edgeRid))
            return true;
      }
      // Check edge lists from VLP relationship variables
      if (val instanceof List) {
        for (final Object item : (List<Object>) val)
          if (item instanceof Edge && LightEdgeRID.isSameEdge(((Edge) item).getIdentity(), edgeRid))
            return true;
      }
    }
    return false;
  }

  /**
   * Checks if an edge matches the type filter.
   * <p>
   * Polymorphic: an edge of type {@code SUB} matches pattern {@code [:BASE]} when
   * {@code SUB} extends {@code BASE} (mirrors the behavior of the native Java
   * traversal API, which uses {@code getBucketIds(true)} for sub-type buckets,
   * and of SQL {@code out('BASE')}).
   */
  private boolean matchesEdgeType(final Edge edge) {
    if (!pattern.hasTypes())
      return true;

    final var edgeType = edge.getType();
    for (final String type : pattern.getTypes())
      if (edgeType.instanceOf(type))
        return true;
    return false;
  }

  /**
   * Checks if an edge matches the inline property filters, e.g. the {@code {transactionId: row.id}} in
   * {@code UNWIND $rows AS row MATCH (a)-[t:TRANSFER {transactionId: row.id}]->(b)}. Resolved against the
   * current row, so a value that is not a literal - a parameter, a variable bound earlier, a property of
   * an UNWIND row - filters on what it stands for instead of matching nothing (issue #5501).
   */
  private boolean matchesEdgeProperties(final Edge edge, final Result currentResult) {
    return InlineProperties.matches(edge, pattern.getProperties(), currentResult, context);
  }

  /**
   * Evaluates the inline WHERE predicate against a pre-populated result.
   * The caller pre-populates {@code evalResult} with the current scope properties once
   * per source vertex; this method only updates the relationship variable binding per edge.
   */
  private boolean matchesEdgeWhereExpression(final Edge edge, final ResultInternal evalResult) {
    if (relationshipVariable != null && !relationshipVariable.isEmpty())
      evalResult.setProperty(relationshipVariable, edge);
    return pattern.getWhereExpression().evaluate(evalResult, context);
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    final String ind = getIndent(depth, indent);
    builder.append(ind);
    builder.append("+ MATCH RELATIONSHIP ");
    builder.append("(").append(sourceVariable).append(")");
    builder.append(pattern);
    builder.append("(").append(targetVariable).append(")");
    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());

      // Show fast path vs standard path statistics
      if (gavUsed || fastPathCount > 0 || standardPathCount > 0) {
        builder.append(", traversal: ");
        if (gavUsed) {
          builder.append("GAV/CSR (").append(gavPathCount).append(" vertices");
          if (gavProvider != null)
            builder.append(", provider=").append(gavProvider.getName());
          builder.append(")");
        } else if (fastPathCount > 0 && standardPathCount > 0) {
          // Mixed: both paths used
          builder.append("mixed [fast: ").append(fastPathCount);
          builder.append(", edges: ").append(standardPathCount).append("]");
        } else if (fastPathCount > 0) {
          // Fast path only
          builder.append("optimized (").append(fastPathCount).append(" vertices)");
        } else {
          // Standard path only
          builder.append("standard (").append(standardPathCount).append(" edges)");
        }
      }
      if (gavProviderDebug != null)
        builder.append(", GAV-debug: ").append(gavProviderDebug);

      builder.append(")");
    }
    return builder.toString();
  }

  private static String getIndent(final int depth, final int indent) {
    return "  ".repeat(Math.max(0, depth * indent));
  }
}
