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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphEngine;
import com.arcadedb.graph.LightEdge;
import com.arcadedb.graph.LinkedVertex;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableLightEdge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.schema.EdgeType;

import java.util.*;

/**
 * Created by luigidellaquila on 28/11/16.
 */
public class CreateEdgesStep extends AbstractExecutionStep {

  private final Identifier  targetClass;
  private final Identifier  targetBucket;
  private final String      uniqueIndexName;
  private final Identifier  fromAlias;
  private final Identifier  toAlias;
  private final boolean     ifNotExists;
  private final boolean     unidirectional;
  // operation stuff
  private       Iterator    fromIter;
  private       Iterator    toIterator;
  private       Vertex      currentFrom;
  private       Vertex      currentTo;
  private       MutableEdge edgeToUpdate; // for upsert
  private       boolean     finished = false;
  private final List        toList   = new ArrayList<>();
  private       Index       uniqueIndex;

  private boolean initiated = false;

  public CreateEdgesStep(
      final Identifier targetClass,
      final Identifier targetBucketName,
      final String uniqueIndex,
      final Identifier fromAlias,
      final Identifier toAlias,
      final boolean unidirectional,
      final boolean ifNotExists,
      final CommandContext context) {
    super(context);
    this.targetClass = targetClass;
    this.targetBucket = targetBucketName;
    this.uniqueIndexName = uniqueIndex;
    this.fromAlias = fromAlias;
    this.toAlias = toAlias;
    this.unidirectional = unidirectional;
    this.ifNotExists = ifNotExists;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    pullPrevious(context, nRecords);

    init();
    return new CreateRecordResultSet() {
      private int currentBatch = 0;

      @Override
      public boolean hasNext() {
        return currentBatch < nRecords && currentFrom != null && !toList.isEmpty()
            && (toIterator.hasNext() || fromIter.hasNext());
      }

      @Override
      public Result next() {
        return next(null);
      }

      @Override
      public Result next(final Object[] properties) {
        if (currentTo == null) {
          loadNextFromTo();
          if (edgeToUpdate != null && !ifNotExists) {
            currentTo = null;
            currentBatch++;
            return new UpdatableResult(edgeToUpdate);
          }
        }

        final long begin = context.isProfiling() ? System.nanoTime() : 0;
        try {

          if (finished || currentBatch >= nRecords)
            throw new NoSuchElementException();

          if (currentTo == null)
            throw new CommandExecutionException("Invalid TO vertex for edge");

          if (currentFrom instanceof LinkedVertex)
            throw DatabaseLinks.readOnly("Creating an edge from", currentFrom.getIdentity());

          if (ifNotExists) {
            // getEdgesConnectedTo reads the edge list of the FROM vertex this transaction holds: currentFrom was loaded before the
            // edges this statement created for the previous TO vertices, and when the first of them created the vertex's first
            // edge-list chunk, currentFrom still has no OUT head and would hide it, so a repeated TO got a second edge (#14809)
            final Iterator<Edge> existingEdges = context.getDatabase().getGraphEngine()
                .getEdgesConnectedTo((VertexInternal) currentFrom, Vertex.DIRECTION.OUT, currentTo, targetClass.getStringValue());
            if (existingEdges.hasNext()) {
              currentTo = null;
              currentBatch++;
              return new UpdatableResult(existingEdgeAsResult(existingEdges.next()));
            }
          }

          final String target = targetBucket != null ? "bucket:" + targetBucket.getStringValue() : targetClass.getStringValue();

          if (unidirectional && context.getDatabase().getSchema().getType(target) instanceof EdgeType t && t.isBidirectional())
            throw new CommandExecutionException(GraphEngine.unidirectionalEdgeOnBidirectionalTypeMessage(target));

          final MutableEdge edge;
          if (edgeToUpdate != null) {
            edge = edgeToUpdate;
          } else {
            // Create unsaved edge - it will be saved later by SaveElementStep
            // This allows UpdateContentStep and ApplyDefaultsStep to run before save
            // Validate the type kind: a vertex or document type used as edge type must fail with a
            // clean schema error, not an internal ClassCastException (issue #5194)
            if (!(context.getDatabase().getSchema().getType(targetClass.getStringValue()) instanceof EdgeType edgeType))
              throw new CommandExecutionException("Type '" + targetClass.getStringValue() + "' is not an edge type");

            if (edgeType.isLightweight()) {
              // The type says the edge lives inside the two vertices. The rest of the pipeline still works:
              // SaveElementStep's save() is a no-op on a record-less RID, and ConnectEdgeStep does the linking.
              if (properties != null && properties.length > 0)
                throw GraphEngine.lightweightEdgeCannotHaveProperties(edgeType.getName());

              context.getDatabase().getGraphEngine()
                  .checkLightEdgeUniqueness((VertexInternal) currentFrom, edgeType, currentTo.getIdentity());

              edge = new MutableLightEdge(context.getDatabase(), edgeType, currentFrom.getIdentity(),
                  currentTo.getIdentity());
            } else {
              edge = new MutableEdge(context.getDatabase(), edgeType, currentFrom.getIdentity(),
                  currentTo.getIdentity());

              // Set properties if provided
              if (properties != null && properties.length > 0) {
                edge.set(properties);
              }
            }

            if (ifNotExists) {
              // The check above read an edge list a concurrent CREATE EDGE ... IF NOT EXISTS may be appending the same edge to (#11482)
              final TransactionContext tx = context.getDatabase().getTransactionIfExists();
              if (tx != null)
                tx.addMergedEdgeBetweenExistingNodes(currentFrom.getIdentity(), currentTo.getIdentity(), edgeType.getName(), null);
            }

            // Store vertices for later connection after save
            context.setVariable("$__ARCADEDB_EDGE_FROM_" + System.identityHashCode(edge), currentFrom);
            context.setVariable("$__ARCADEDB_EDGE_TO_" + System.identityHashCode(edge), currentTo);
            context.setVariable("$__ARCADEDB_EDGE_TYPE_" + System.identityHashCode(edge), edgeType);
          }

          final UpdatableResult result = new UpdatableResult(edge);
          currentTo = null;
          currentBatch++;
          return result;
        } finally {
          if (context.isProfiling()) {
            cost += System.nanoTime() - begin;
          }
        }
      }
    };
  }

  private void init() {
    synchronized (this) {
      if (this.initiated)
        return;

      initiated = true;
    }
    Object fromValues = context.getVariable(fromAlias.getStringValue());
    if (fromValues == null)
      throw nullEndpoint("FROM");
    if (fromValues instanceof Iterable iterable && !(fromValues instanceof Identifiable))
      fromValues = iterable.iterator();
    else if (!(fromValues instanceof Iterator))
      fromValues = Set.of(fromValues).iterator();

    if (fromValues instanceof InternalResultSet set)
      fromValues = set.copy();

    Object toValues = context.getVariable(toAlias.getStringValue());
    if (toValues == null)
      throw nullEndpoint("TO");
    if (toValues instanceof Iterable iterable && !(toValues instanceof Identifiable))
      toValues = iterable.iterator();
    else if (!(toValues instanceof Iterator))
      toValues = Set.of(toValues).iterator();

    if (toValues instanceof InternalResultSet set)
      toValues = set.copy();

    fromIter = (Iterator) fromValues;
    if (fromIter instanceof ResultSet set) {
      try {
        set.reset();
      } catch (final Exception ignore) {
      }
    }

    final Iterator toIter = (Iterator) toValues;

    if (toIter instanceof ResultSet set) {
      try {
        set.reset();
      } catch (final Exception ignore) {
      }
    }

    while (toIter != null && toIter.hasNext())
      toList.add(toIter.next());

    toIterator = toList.iterator();

    currentFrom = fromIter != null && fromIter.hasNext() ? asVertex(fromIter.next()) : null;

    if (uniqueIndexName != null) {
      final DatabaseInternal database = context.getDatabase();
      uniqueIndex = database.getSchema().getIndexByName(uniqueIndexName);
      if (uniqueIndex == null)
        throw new SchemaException("Index not found for upsert: " + uniqueIndexName);
    }
  }

  protected void loadNextFromTo() {
    final long begin = context.isProfiling() ? System.nanoTime() : 0;
    try {
      edgeToUpdate = null;
      this.currentTo = null;
      if (!toIterator.hasNext()) {
        toIterator = toList.iterator();
        if (!fromIter.hasNext()) {
          finished = true;
          return;
        }
        currentFrom = asVertex(fromIter.next());
      }
      if (toIterator.hasNext() || (toList.size() > 0 && fromIter.hasNext())) {
        if (currentFrom == null) {
          if (!fromIter.hasNext()) {
            finished = true;
            return;
          }
        }

        final Object obj = toIterator.next();

        currentTo = asVertex(obj);
        if (currentTo == null) {
          throw new CommandExecutionException("Invalid TO vertex for edge");
        }

        if (isUpsert()) {
          final Edge existingEdge = getExistingEdge(currentFrom, currentTo);
          if (existingEdge != null) {
            edgeToUpdate = forUpsert(existingEdge.modify());
          }
        }

      } else {
        this.currentTo = null;
      }
    } finally {
      if (context.isProfiling()) {
        cost += System.nanoTime() - begin;
      }
    }
  }

  private Edge getExistingEdge(final Vertex currentFrom, final Vertex currentTo) {
    final RID[] key = new RID[] { currentFrom.getIdentity(), currentTo.getIdentity() };

    // #5662: try-with-resources - at most one entry is read out of the cursor, which is therefore never drained
    try (final IndexCursor cursor = uniqueIndex.get(key)) {
      if (cursor.hasNext())
        return cursor.next().asEdge();
    }

    return null;
  }

  private boolean isUpsert() {
    return uniqueIndex != null;
  }

  private Vertex asVertex(Object currentFrom) {
    if (currentFrom instanceof RID iD)
      currentFrom = iD.getRecord();

    if (currentFrom instanceof Result result) {
      // First try to get the vertex directly
      final var vertexOpt = result.getVertex();
      if (vertexOpt.isPresent()) {
        currentFrom = vertexOpt.get();
      } else {
        // If no vertex, try to extract @rid property (for projection results) - issue #3315
        Object rid = result.getProperty("@rid");
        if (rid == null)
          rid = result.getProperty("rid");
        if (rid != null)
          currentFrom = rid;
        else if (result.isElement())
          // a record that is not a vertex: refused below by its RID and kind, not by the JSON of its whole content
          currentFrom = result.getElement().get();
        else
          throw new TypeMismatchException("Invalid vertex for edge creation: " + result);
      }
    }

    // An endpoint that is not a vertex is the caller's mistake: it is refused with a TypeMismatchException, a client error for
    // every protocol, and a message of our own. Casting the record to a vertex raised a ClassCastException instead, which
    // reached the client as a raw Java exception under an HTTP 500 (#12425)
    if (currentFrom instanceof Vertex vertex)
      return vertex;

    if (currentFrom instanceof Document document)
      throw new TypeMismatchException(notAVertexMessage(document));

    // A RID given as text, or as the @rid of a projection: the record it names is read and judged like any other endpoint, so
    // a document is refused as the wrong kind of record and not answered as a record that does not exist
    if (RID.is(currentFrom))
      return asVertex(getContext().getDatabase().newRID(currentFrom.toString()).getRecord());

    throw new TypeMismatchException(
        "Invalid vertex for edge creation: " + (currentFrom == null ? "null" : currentFrom.toString()));
  }

  /**
   * A FROM or TO that evaluates to null (a variable that is not set, a LET that holds null) is the caller's mistake. It is
   * refused like a null element of a list, with a message and a client error, and not with the bare NullPointerException of
   * {@code Set.of(null)} (#13401).
   */
  private static TypeMismatchException nullEndpoint(final String side) {
    return new TypeMismatchException(
        "Invalid vertex for edge creation: the " + side + " expression evaluated to null (a variable that is not set, for example)");
  }

  private static String notAVertexMessage(final Document document) {
    final RID identity = document.getIdentity();
    return "Invalid vertex for edge creation: the " + (document instanceof Edge ? "edge" : "document")
        + (identity != null ? " " + identity : "") + " is not a vertex";
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    String result = spaces + "+ FOR EACH x in " + fromAlias + "\n";
    result += spaces + "    FOR EACH y in " + toAlias + "\n";
    result +=
        spaces + "       CREATE EDGE " + targetClass + " FROM x TO y " + (unidirectional ? "UNIDIRECTIONAL" : "BIDIRECTIONAL");
    if (context.isProfiling())
      result += " (" + getCostFormatted() + ")";

    if (targetBucket != null)
      result += "\n" + spaces + "       (target cluster " + targetBucket + ")";

    return result;
  }

  @Override
  public boolean canBeCached() {
    return true;
  }

  @Override
  public ExecutionStep copy(final CommandContext context) {
    return new CreateEdgesStep(
        targetClass == null ? null : targetClass.copy(),
        targetBucket == null ? null : targetBucket.copy(),
        uniqueIndexName,
        fromAlias == null ? null : fromAlias.copy(),
        toAlias == null ? null : toAlias.copy(),
        unidirectional,
        ifNotExists,
        context);
  }

  /**
   * The upsert writes the statement's own SET/CONTENT values, not values computed from the edge it found, so a commit
   * landing in between leaves nothing to lose: no stale-read refusal (#8610).
   */
  private static MutableEdge forUpsert(final MutableEdge edge) {
    edge.clearBasedOnStaleRead();
    return edge;
  }

  /**
   * The edge {@code IF NOT EXISTS} found, as the row the statement returns. A lightweight edge has no record to modify, so it
   * is returned as the mutable form of itself, the one a creation of it returns (issue #12133): it carries no properties, so
   * nothing of it is lost. As for a record-backed edge, a SET of the statement is not applied to an edge that already exists.
   */
  private static MutableEdge existingEdgeAsResult(final Edge existing) {
    if (existing instanceof LightEdge)
      return new MutableLightEdge(existing.getDatabase(), (EdgeType) existing.getType(), existing.getOut(), existing.getIn());
    return forUpsert(existing.modify());
  }
}
