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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DeferredExistenceChecks;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.CreateClause;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.SetClause;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.executor.CreatedReadonlyRecords;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.CypherValues;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.executor.LabelReplacements;
import com.arcadedb.query.opencypher.parser.CypherASTBuilder;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.*;
import com.arcadedb.schema.DocumentType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Execution step for CREATE clause.
 * Creates new vertices and/or edges in the graph.
 * <p>
 * Examples:
 * - CREATE (n:Person {name: 'Alice', age: 30})
 * - CREATE (a)-[r:KNOWS]->(b)
 * - CREATE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})
 * <p>
 * Can work standalone or chained after MATCH for context-dependent creation.
 */
public class CreateStep extends AbstractExecutionStep {
  private final CreateClause createClause;
  private final ExpressionEvaluator evaluator;
  // The items of the SET clause that follows this CREATE and that this step writes with the node they name, by node
  // variable (issue #8735); null when no SET was absorbed
  private       Map<String, List<SetClause.SetItem>> absorbedSetItems;
  // The statement's record of the nodes and relationships it created whose type has a READONLY property (issue #14551), resolved on
  // the first creation
  private       CreatedReadonlyRecords               createdRecords;
  private       boolean                              oneRowAtATime;
  // The deadline and the termination of the statement, asked for a row that is dropped; resolved on the first one
  private       WorkGuard                            droppedRowGuard;

  // Detailed profiling metrics
  private long vertexCreationTime = 0;
  private long edgeCreationTime = 0;
  private long propertyEvaluationTime = 0;
  private long saveOperationTime = 0;
  private long vertexCount = 0;
  private long edgeCount = 0;
  private long transactionCommits = 0;
  private long batchCount = 0;

  public CreateStep(final CreateClause createClause, final CommandContext context,
                    final CypherFunctionFactory functionFactory) {
    super(context);
    this.createClause = createClause;
    this.evaluator = functionFactory != null ? new ExpressionEvaluator(functionFactory) : null;
  }

  /**
   * Takes over the {@code SET} clause that directly follows this CREATE, when it can be written together with the
   * nodes it names (issue #8735): each node is then written once, with the properties the SET gives it, instead of
   * saved and grown by a second write. A SET that cannot be folded stays a step of its own.
   *
   * @return true when this step now applies the clause, and the caller must not add a step for it
   */
  public boolean absorbSet(final SetClause setClause) {
    if (absorbedSetItems != null || evaluator == null || createClause.isEmpty())
      return false;

    final Set<String> created = new HashSet<>();
    final Set<String> targets = new HashSet<>();
    for (final PathPattern pattern : createClause.getPathPatterns()) {
      if (pattern.getPathVariable() != null)
        created.add(pattern.getPathVariable());
      for (final NodePattern node : pattern.getNodes())
        if (node != null && node.getVariable() != null) {
          created.add(node.getVariable());
          // A node of a longer path may name an entity the row already holds, which this step does not create
          if (pattern.isSingleNode())
            targets.add(node.getVariable());
        }
      for (int i = 0; i < pattern.getRelationshipCount(); i++)
        if (pattern.getRelationship(i).getVariable() != null)
          created.add(pattern.getRelationship(i).getVariable());
    }

    // A label is not folded into a CREATE, whose own pattern can name it: MERGE only (issue #13481)
    if (!NewNodeSetFolding.isFoldable(setClause, targets::contains, created, false))
      return false;

    final Map<String, List<SetClause.SetItem>> byVariable = new HashMap<>();
    for (final SetClause.SetItem item : setClause.getItems())
      byVariable.computeIfAbsent(item.getVariable(), k -> new ArrayList<>()).add(item);
    absorbedSetItems = byVariable;
    return true;
  }

  /**
   * Called when a write clause before this one runs the rows in their order and one after it writes too: the rows are handed out
   * one at a time, without asking the input for the next row, which would run the write before it for that row (issue #16131).
   */
  public void streamRowsOneAtATime() {
    oneRowAtATime = true;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    final boolean hasInput = prev != null;

    return new ResultSet() {
      private ResultSet prevResults = null;
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex = 0;
      private boolean finished = false;
      private boolean createdStandalone = false;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size()) {
          return true;
        }

        if (finished) {
          return false;
        }

        // Fetch more results
        fetchMore(oneRowAtATime ? 1 : nRecords);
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
          // Chained CREATE: create for each input result
          if (prevResults == null) {
            prevResults = prev.syncPull(context, nRecords);
          }

          // Get batch size from configuration
          final int batchSize = (Integer) GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.getValue();
          final boolean useBatching = batchSize > 0;

          if (useBatching) {
            // BATCHED MODE: accumulate records and create in batches
            final List<Result> batchInputs = new ArrayList<>(Math.min(batchSize, n));

            while (buffer.size() < n && prevResults.hasNext()) {
              batchInputs.add(prevResults.next());

              // Flush batch when full or no more records
              if (oneRowAtATime || batchInputs.size() >= batchSize || !prevResults.hasNext()) {
                final long begin = context.isProfiling() ? System.nanoTime() : 0;
                try {
                  if (context.isProfiling()) {
                    rowCount += batchInputs.size();
                    batchCount++;
                  }

                  final List<Result> createdResults = createPatternsBatch(batchInputs);
                  buffer.addAll(createdResults);

                  if (context.isProfiling()) {
                    // Track transaction commits by checking if a new transaction was created
                    transactionCommits++;
                  }
                } finally {
                  if (context.isProfiling())
                    cost += System.nanoTime() - begin;
                }
                batchInputs.clear();

                // Stop if we've filled the requested buffer size
                if (buffer.size() >= n)
                  break;
              }
            }
          } else {
            // UNBATCHED MODE (legacy): create one record at a time
            while (buffer.size() < n && prevResults.hasNext()) {
              final Result inputResult = prevResults.next();
              final long begin = context.isProfiling() ? System.nanoTime() : 0;
              try {
                if (context.isProfiling()) {
                  rowCount++;
                  transactionCommits++; // Each unbatched create is its own transaction
                }

                final Result createdResult = createPatterns(inputResult);
                if (createdResult != null)
                  buffer.add(createdResult);
              } finally {
                if (context.isProfiling())
                  cost += System.nanoTime() - begin;
              }
            }
          }

          // One row at a time does not look ahead: the next call finds out when there is no other row
          if ((!oneRowAtATime || buffer.isEmpty()) && !prevResults.hasNext()) {
            finished = true;
          }
        } else {
          // Standalone CREATE: create once
          if (!createdStandalone) {
            final long begin = context.isProfiling() ? System.nanoTime() : 0;
            try {
              if (context.isProfiling())
                rowCount++;

              final Result createdResult = createPatterns(null);
              if (createdResult != null)
                buffer.add(createdResult);
              createdStandalone = true;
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
        CreateStep.this.close();
      }
    };
  }

  /**
   * Points the row at the live copy of every node or relationship a label write replaced since the row was read (the write
   * rewrites the record under the type of its new label set and deletes the original). The rows reach this step in batches,
   * so a label write of a later row can replace a record an earlier row of the batch holds (issue #13881). Free while the
   * statement replaced nothing.
   */
  private void redirectToLiveRecords(final ResultInternal row) {
    final LabelReplacements replacements = LabelReplacements.existing(context);
    if (replacements != null)
      replacements.redirect(row);
  }

  /**
   * Creates vertices and edges according to the path patterns.
   * Uses database.transaction() to get automatic retry on MVCC conflicts.
   *
   * @param inputResult input result from previous step (may be null for standalone CREATE)
   * @return result containing all created elements, or null when the row is dropped (see {@link #createPaths})
   */
  private Result createPatterns(final Result inputResult) {
    final Database database = context.getDatabase();
    final AtomicReference<ResultInternal> resultRef = new AtomicReference<>();
    final QueryStatistics stats = context.getStatistics();
    final QueryStatistics statsSnapshot = stats.copy();

    // Use database.transaction() for automatic retry on NeedRetryException/ConcurrentModificationException
    // joinCurrentTx=true means it will join an existing transaction if one is active
    database.transaction(() -> {
      // database.transaction retries this block on MVCC/duplicate-key conflict; reset the counters
      // to the pre-attempt snapshot so a retried attempt does not double-count creations.
      stats.restore(statsSnapshot);
      final ResultInternal result = new ResultInternal();

      // Copy input properties if present
      if (inputResult != null) {
        for (final String prop : inputResult.getPropertyNames()) {
          result.setProperty(prop, inputResult.getProperty(prop));
        }
      }
      redirectToLiveRecords(result);

      resultRef.set(createPaths(result) ? result : null);
    }, true);

    return resultRef.get();
  }

  /**
   * Creates vertices and edges for a batch of input results in a single transaction.
   * This is significantly faster than creating one transaction per record.
   *
   * @param inputResults list of input results from previous step
   * @return list of results containing all created elements
   */
  private List<Result> createPatternsBatch(final List<Result> inputResults) {
    final Database database = context.getDatabase();
    final List<Result> createdResults = new ArrayList<>(inputResults.size());
    final QueryStatistics stats = context.getStatistics();
    final QueryStatistics statsSnapshot = stats.copy();

    // Execute all creates in a SINGLE transaction
    database.transaction(() -> {
      // database.transaction retries this block on MVCC/duplicate-key conflict; reset the counters
      // to the pre-attempt snapshot so a retried attempt does not double-count creations, and clear
      // any partial results accumulated by a previous attempt.
      stats.restore(statsSnapshot);
      createdResults.clear();
      for (final Result inputResult : inputResults) {
        final ResultInternal result = new ResultInternal();

        // Copy input properties if present
        if (inputResult != null) {
          for (final String prop : inputResult.getPropertyNames()) {
            result.setProperty(prop, inputResult.getProperty(prop));
          }
        }
        redirectToLiveRecords(result);

        if (createPaths(result))
          createdResults.add(result);
      }
    }, true);

    return createdResults;
  }

  private CreatedReadonlyRecords createdRecords() {
    if (createdRecords == null)
      createdRecords = CreatedReadonlyRecords.of(context);
    return createdRecords;
  }

  /**
   * Creates a complete path (vertices and edges).
   * <p>
   * Everything written here is a pattern element, so an existence constraint one of them does not satisfy yet is
   * the statement's business until the statement ends - a {@code SET} of the same statement may be what supplies
   * the property (issue #7945). See {@link DeferredExistenceChecks#patternCreate}.
   */
  private boolean createPath(final PathPattern pathPattern, final ResultInternal result) {
    try (final DeferredExistenceChecks.PatternCreate ignored = DeferredExistenceChecks.patternCreate(
        (DatabaseInternal) context.getDatabase())) {
      return createPathElements(pathPattern, result);
    }
  }

  /**
   * Creates every path pattern of the clause for one row, up to the first whose node a before-create listener refused (issue
   * #14698). The row of a refused node is dropped, as SQL answers no row for a refused record: the clauses after this one never
   * see a node that does not exist, and the patterns after it are not created, since one of them may name the variable the
   * refused node was to be bound to. What the patterns before it created stays.
   *
   * @return false when the row is dropped
   */
  private boolean createPaths(final ResultInternal result) {
    for (final PathPattern pathPattern : createClause.getPathPatterns())
      if (!createPath(pathPattern, result)) {
        // A row that answers nothing never reaches the statement's own deadline check, which is asked per answered row: the
        // deadline and the termination are asked here, so rows that are all refused do not run past them
        if (droppedRowGuard == null)
          droppedRowGuard = WorkGuard.forCommandDeadline(context);
        droppedRowGuard.check();
        return false;
      }
    return true;
  }

  /**
   * @return false when a before-create listener refused the node of a single-node pattern. A refused node of a path fails the
   *         statement with {@link RecordVetoedException}: its relationships have no endpoint, and a refused relationship fails the
   *         statement the same way ({@code GraphEngine.newEdge})
   */
  private boolean createPathElements(final PathPattern pathPattern, final ResultInternal result) {
    if (pathPattern.isSingleNode()) {
      // Simple node creation: CREATE (n:Person {name: 'Alice'})
      final NodePattern nodePattern = pathPattern.getFirstNode();
      final Vertex vertex = createVertex(nodePattern, result);
      if (vertex.getIdentity() == null)
        return false;
      if (nodePattern.getVariable() != null)
        result.setProperty(nodePattern.getVariable(), vertex);
      // CREATE p = (a:A) binds p to the one-node path, as a pattern with relationships does (issue #14182)
      if (pathPattern.hasPathVariable())
        result.setProperty(pathPattern.getPathVariable(), new TraversalPath(vertex));
    } else {
      // Path with relationships: CREATE (a)-[r:KNOWS]->(b)
      final List<Vertex> vertices = new ArrayList<>();

      // Create all vertices in the path
      for (int i = 0; i <= pathPattern.getRelationshipCount(); i++) {
        final NodePattern nodePattern = pathPattern.getNode(i);
        // The node an earlier clause bound, if any. Bound to null (an OPTIONAL MATCH that found nothing) or to something
        // that is not a node, the relationship has no endpoint and the statement fails, as on Neo4j: a node used to be
        // created in its place (issue #10191)
        Vertex vertex = WritePatternChecks.boundEndpoint(result, nodePattern.getVariable());
        // One bound to a bare RID is the vertex from now on, as for every other clause of the statement
        if (vertex != null && result.getProperty(nodePattern.getVariable()) != vertex)
          result.setProperty(nodePattern.getVariable(), vertex);

        // Create vertex if not found
        if (vertex == null) {
          vertex = createVertex(nodePattern, result);
          if (vertex.getIdentity() == null)
            throw RecordVetoedException.ofCreate(vertex.getTypeName());
          if (nodePattern.getVariable() != null) {
            result.setProperty(nodePattern.getVariable(), vertex);
          }
        }

        vertices.add(vertex);
      }

      // Create relationships between vertices
      final List<Edge> edges = new ArrayList<>();
      for (int i = 0; i < pathPattern.getRelationshipCount(); i++) {
        final RelationshipPattern relPattern = pathPattern.getRelationship(i);
        final Vertex fromVertex;
        final Vertex toVertex;

        if (relPattern.getDirection() == Direction.IN) {
          fromVertex = vertices.get(i + 1);
          toVertex = vertices.get(i);
        } else {
          fromVertex = vertices.get(i);
          toVertex = vertices.get(i + 1);
        }

        final Edge edge = createEdge(fromVertex, toVertex, relPattern, result);
        edges.add(edge);
        if (relPattern.getVariable() != null) {
          result.setProperty(relPattern.getVariable(), edge);
        }
      }

      // Build and assign path variable if specified (e.g., CREATE p=(...)-[...]->(...))
      if (pathPattern.hasPathVariable()) {
        final TraversalPath path = new TraversalPath(vertices.get(0));
        for (int i = 0; i < edges.size(); i++)
          path.addStep(edges.get(i), vertices.get(i + 1));
        result.setProperty(pathPattern.getPathVariable(), path);
      }
    }
    return true;
  }

  /**
   * Creates a vertex from a node pattern.
   * <p>
   * Supports multi-label vertices. When multiple labels are specified
   * (e.g., CREATE (n:Person:Developer)), a composite type is automatically
   * created that extends all label types.
   *
   * @return the vertex, with no identity when a before-create listener refused it
   */
  private Vertex createVertex(final NodePattern pattern, final Result currentResult) {
    // Dynamic labels - CREATE (n:$($label)) - are evaluated for this row first (issue #10683)
    final NodePattern nodePattern = DynamicNodeLabels.resolve(pattern, currentResult, evaluator, context, "CREATE");
    final long startVertex = context.isProfiling() ? System.nanoTime() : 0;

    // No label written: land in the reserved sentinel directly, bypassing ensureCompositeType - that method's
    // job is turning USER-WRITTEN labels into a type name, and it refuses one literally equal to the sentinel
    // (issue #6395 review: CREATE (:`~NO_LABEL~`) must not be able to land a vertex on the same type an
    // unlabelled CREATE does). Passing the sentinel through it as though it were a written label would collide
    // with that guard on every unlabelled CREATE.
    final String typeName;
    if (nodePattern.hasLabels()) {
      // Every label here is one this statement introduces, so this is where a label that cannot become a type
      // name is refused - ensureCompositeType sees resulting label sets, which may legitimately contain a
      // separator-carrying label the vertex already had (issue #8100, and #6363 for why not there).
      Labels.requireUsableLabelNames(nodePattern.getLabels(), "a label in CREATE");
      typeName = Labels.ensureCompositeType(context.getDatabase().getSchema(), nodePattern.getLabels());
    } else {
      typeName = Labels.NO_LABEL_TYPE;
      context.getDatabase().getSchema().getOrCreateVertexType(Labels.NO_LABEL_TYPE);
    }

    final MutableVertex vertex = context.getDatabase().newVertex(typeName);

    // Set properties from pattern
    if (nodePattern.hasProperties()) {
      final long startProps = context.isProfiling() ? System.nanoTime() : 0;
      if (nodePattern.getPropertiesParameterName() != null)
        setPropertiesFromParameter(vertex, nodePattern.getPropertiesParameterName());
      else
        setProperties(vertex, nodePattern.getProperties(), currentResult);
      if (context.isProfiling())
        propertyEvaluationTime += System.nanoTime() - startProps;
    }

    final int patternProperties = vertex.getPropertyNames().size();
    final List<SetClause.SetItem> folded =
        absorbedSetItems != null && nodePattern.getVariable() != null ? absorbedSetItems.get(nodePattern.getVariable()) : null;

    final long startSave = context.isProfiling() ? System.nanoTime() : 0;
    final int assignedBySet;
    if (folded != null)
      assignedBySet = NewNodeSetFolding.applyAndSave(folded, vertex, currentResult, evaluator, context);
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
    // getPropertyNames() on a freshly created record is exactly the user-set properties (labels/type are not properties).
    stats.addPropertiesSet(patternProperties + assignedBySet);

    if (context.isProfiling()) {
      saveOperationTime += System.nanoTime() - startSave;
      vertexCount++;
      vertexCreationTime += System.nanoTime() - startVertex;
    }

    return vertex;
  }

  /**
   * Creates an edge between two vertices.
   */
  private Edge createEdge(final Vertex fromVertex, final Vertex toVertex, final RelationshipPattern relPattern, final Result currentResult) {
    final long startEdge = context.isProfiling() ? System.nanoTime() : 0;

    final String type = relPattern.hasTypes() ? relPattern.getFirstType() : "EDGE";

    // Ensure edge type exists (Cypher auto-creates types)
    // getOrCreateEdgeType returns quickly if the type already exists (schema cache lookup)
    if (!context.getDatabase().getSchema().existsType(type)) {
      Labels.requireUsableRelationshipTypeName(type);
      context.getDatabase().getSchema().getOrCreateEdgeType(type);
    }

    // Evaluate edge properties BEFORE creating the edge so they are passed to newEdge() and set
    // before the internal save()/validation. Otherwise edges with mandatory properties fail
    // validation inside newEdge() (issue #4413).
    final long startProps = context.isProfiling() ? System.nanoTime() : 0;
    final Object[] edgeProperties;
    if (relPattern.hasProperties()) {
      if (relPattern.getPropertiesParameterName() != null)
        edgeProperties = buildPropertiesFromParameter(context.getDatabase().getSchema().getType(type),
            relPattern.getPropertiesParameterName());
      else
        edgeProperties = buildEdgeProperties(context.getDatabase().getSchema().getType(type), relPattern.getProperties(),
            currentResult);
    } else
      edgeProperties = null;
    if (context.isProfiling())
      propertyEvaluationTime += System.nanoTime() - startProps;

    final long startSave = context.isProfiling() ? System.nanoTime() : 0;
    final MutableEdge edge = edgeProperties != null
        ? fromVertex.newEdge(type, toVertex, edgeProperties)
        : fromVertex.newEdge(type, toVertex);
    createdRecords().register(edge);

    final QueryStatistics stats = context.getStatistics();
    stats.incRelationshipsCreated();
    // getPropertyNames() on a freshly created record is exactly the user-set properties (labels/type are not properties).
    stats.addPropertiesSet(edge.getPropertyNames().size());

    if (context.isProfiling()) {
      saveOperationTime += System.nanoTime() - startSave;
      edgeCount++;
      edgeCreationTime += System.nanoTime() - startEdge;
    }

    return edge;
  }

  /**
   * Sets properties on a document from a property map.
   * Property values can be:
   * - Literal values (already evaluated)
   * - ParameterReference objects (to be resolved from context parameters)
   * - Expression objects (to be evaluated in the context of the current result)
   */
  private void setProperties(final MutableDocument document, final Map<String, Object> properties, final Result currentResult) {
    for (final Map.Entry<String, Object> entry : properties.entrySet()) {
      // Intern property names to reduce string allocations in bulk operations
      final String key = entry.getKey().intern();
      Object value = entry.getValue();
      // What the query wrote for this property, kept so a refused value can say where it came from - the
      // evaluated value alone cannot (issue #7729). A parameter reference is described by its name, an expression
      // by its own text; a literal needs no description and contributes none.
      Object rawValue = null;

      // Resolve parameter references
      if (value instanceof CypherASTBuilder.ParameterReference) {
        final String paramName = ((CypherASTBuilder.ParameterReference) value).getName();
        rawValue = paramName;
        value = context.getInputParameters().get(paramName);
      }
      // Evaluate Expression objects (e.g., property access, function calls like rand())
      else if (value instanceof Expression) {
        final Expression expr = (Expression) value;
        rawValue = expr;
        if (evaluator != null)
          value = evaluator.evaluate(expr, currentResult, context);
        else
          value = expr.evaluate(currentResult, context);
      }

      // In Cypher, null property values are not stored, so a null for a NOTNULL property is refused here: the validator
      // would never see it (issue #13227)
      if (value != null)
        document.set(key, convertTemporalForStorage(value, key, rawValue));
      else
        DocumentValidator.requireNullAllowed(document.getType(), key, null);
    }
  }

  /**
   * Sets properties on a document from a parameter that resolves to a map at runtime.
   * Used for bare parameter properties syntax (e.g., CREATE (n:User $props)).
   */
  private void setPropertiesFromParameter(final MutableDocument document, final String parameterName) {
    for (final Map.Entry<String, Object> entry : propertiesParameter(parameterName, "node").entrySet()) {
      final Object value = entry.getValue();
      if (value != null)
        document.set(entry.getKey(), convertTemporalForStorage(value, entry.getKey(), parameterName));
      else
        DocumentValidator.requireNullAllowed(document.getType(), entry.getKey(), null);
    }
  }

  /**
   * The map a bare parameter property pattern ({@code CREATE (n $p)}, {@code CREATE ()-[:R $p]->()}) takes its properties
   * from. A value that is not a map, null included, is refused as Neo4j refuses it, before the element is created, instead of
   * creating it without properties (issue #13288). A parameter the caller did not bind at all is refused earlier.
   *
   * @param element "node" or "relationship", for the message
   */
  @SuppressWarnings("unchecked")
  private Map<String, Object> propertiesParameter(final String parameterName, final String element) {
    final Object paramValue = context.getInputParameters().get(parameterName);
    if (paramValue instanceof Map)
      return (Map<String, Object>) paramValue;
    if (paramValue == null)
      throw new TypeMismatchException(
          "Parameter '" + parameterName + "' provided for " + element + " creation is not a Map, instead got NO_VALUE");
    throw new TypeMismatchException(
        "Type mismatch for parameter '" + parameterName + "': expected Map but was " + CypherFunctionHelper.cypherTypeName(paramValue));
  }

  /**
   * Converts CypherTemporalValue objects (and collections of them) to types ArcadeDB can serialize, and rejects a
   * value a property cannot hold. Delegates to {@link CypherValues#coerceAndValidatePropertyValue} so CREATE refuses
   * a map property value - {@code CREATE (n {m: $m})} with {@code $m} a map - exactly like {@link SetClauseApplier}
   * already does for SET/MERGE, instead of silently storing something no other openCypher write clause accepts
   * (issue #7629).
   */
  private static Object convertTemporalForStorage(final Object value, final String propertyName,
      final Object valueOrigin) {
    return CypherValues.coerceAndValidatePropertyValue(value, propertyName, valueOrigin);
  }

  /**
   * Builds an alternating key/value array of edge properties from a property map, ready to be passed
   * to {@link com.arcadedb.graph.Vertex#newEdge}. Evaluating and passing the properties at edge
   * creation time ensures mandatory-property validation (performed inside newEdge's save) sees them.
   * Property values can be:
   * - Literal values (already evaluated)
   * - ParameterReference objects (to be resolved from context parameters)
   * - Expression objects (to be evaluated in the context of the current result)
   */
  private Object[] buildEdgeProperties(final DocumentType edgeType, final Map<String, Object> properties,
      final Result currentResult) {
    final List<Object> keyValues = new ArrayList<>(properties.size() * 2);
    for (final Map.Entry<String, Object> entry : properties.entrySet()) {
      // Intern property names to reduce string allocations in bulk operations
      final String key = entry.getKey().intern();
      Object value = entry.getValue();
      // What the query wrote for this property, kept so a refused value can say where it came from - the
      // evaluated value alone cannot (issue #7729). A parameter reference is described by its name, an expression
      // by its own text; a literal needs no description and contributes none.
      Object rawValue = null;

      // Resolve parameter references
      if (value instanceof CypherASTBuilder.ParameterReference) {
        final String paramName = ((CypherASTBuilder.ParameterReference) value).getName();
        rawValue = paramName;
        value = context.getInputParameters().get(paramName);
      }
      // Evaluate Expression objects (e.g., property access, function calls like rand())
      else if (value instanceof Expression) {
        final Expression expr = (Expression) value;
        rawValue = expr;
        if (evaluator != null)
          value = evaluator.evaluate(expr, currentResult, context);
        else
          value = expr.evaluate(currentResult, context);
      }

      // In Cypher, null property values are not stored, and one for a NOTNULL property is refused (issue #13227)
      if (value != null) {
        keyValues.add(key);
        keyValues.add(convertTemporalForStorage(value, key, rawValue));
      } else
        DocumentValidator.requireNullAllowed(edgeType, key, null);
    }
    return keyValues.toArray();
  }

  /**
   * Builds an alternating key/value array of properties from a parameter that resolves to a map at
   * runtime. Used for bare parameter properties syntax (e.g., CREATE (a)-[:REL $props]->(b)).
   */
  private Object[] buildPropertiesFromParameter(final DocumentType edgeType, final String parameterName) {
    final Map<String, Object> map = propertiesParameter(parameterName, "relationship");
    final List<Object> keyValues = new ArrayList<>(map.size() * 2);
    for (final Map.Entry<String, Object> entry : map.entrySet()) {
      final Object value = entry.getValue();
      if (value != null) {
        keyValues.add(entry.getKey());
        keyValues.add(convertTemporalForStorage(value, entry.getKey(), parameterName));
      } else
        DocumentValidator.requireNullAllowed(edgeType, entry.getKey(), null);
    }
    return keyValues.toArray();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    final String ind = getIndent(depth, indent);
    builder.append(ind);
    builder.append("+ CREATE");
    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");

      // Add detailed breakdown if we have metrics
      if (vertexCount > 0 || edgeCount > 0) {
        builder.append("\n").append(ind).append("  ");
        if (vertexCount > 0) {
          builder.append("├─ Vertices: ").append(vertexCount);
          builder.append(" (").append(formatTime(vertexCreationTime)).append(")");
        }
        if (edgeCount > 0) {
          if (vertexCount > 0)
            builder.append("\n").append(ind).append("  ");
          builder.append("├─ Edges: ").append(edgeCount);
          builder.append(" (").append(formatTime(edgeCreationTime)).append(")");
        }
        if (propertyEvaluationTime > 0) {
          builder.append("\n").append(ind).append("  ");
          builder.append("├─ Property eval: ").append(formatTime(propertyEvaluationTime));
          final double propPercent = 100.0 * propertyEvaluationTime / cost;
          builder.append(String.format(Locale.ROOT, " (%.1f%%)", propPercent));
        }
        if (saveOperationTime > 0) {
          builder.append("\n").append(ind).append("  ");
          builder.append("├─ Save ops: ").append(formatTime(saveOperationTime));
          final double savePercent = 100.0 * saveOperationTime / cost;
          builder.append(String.format(Locale.ROOT, " (%.1f%%)", savePercent));
        }
        if (batchCount > 0) {
          builder.append("\n").append(ind).append("  ");
          builder.append("└─ Batches: ").append(batchCount);
          builder.append(" (tx commits: ~").append(transactionCommits).append(")");
          if (vertexCount > 0 || edgeCount > 0) {
            final long totalEntities = vertexCount + edgeCount;
            final long avgPerBatch = totalEntities / batchCount;
            builder.append(", avg ").append(avgPerBatch).append("/batch");
          }
        }
      }
    }
    return builder.toString();
  }

  private String formatTime(final long nanos) {
    if (nanos < 1000)
      return nanos + "ns";
    if (nanos < 1_000_000)
      return String.format(Locale.ROOT, "%.1fμs", nanos / 1000.0);
    if (nanos < 1_000_000_000)
      return String.format(Locale.ROOT, "%.1fms", nanos / 1_000_000.0);
    return String.format(Locale.ROOT, "%.2fs", nanos / 1_000_000_000.0);
  }

  private static String getIndent(final int depth, final int indent) {
    return "  ".repeat(Math.max(0, depth * indent));
  }
}
