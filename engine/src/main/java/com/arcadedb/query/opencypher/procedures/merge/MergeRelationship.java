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
package com.arcadedb.query.opencypher.procedures.merge;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.LightEdge;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.executor.CypherVertexReload;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Procedure: merge.relationship(startNode, relType, matchProps, createProps, endNode, onMatchProps = {})
 * <p>
 * Merges a relationship between two nodes. If a relationship with the specified type
 * and matching properties exists, it returns the existing relationship. Otherwise,
 * it creates a new relationship with both matchProps and createProps.
 * </p>
 * <p>
 * As a {@code MERGE (a)-[r:TYPE {matchProps}]->(b)} does, it answers every relationship that matches, one row each, and
 * applies {@code onMatchProps} to each of them: with parallel relationships between the two nodes there can be several
 * (issue #14168).
 * </p>
 * <p>
 * The trailing {@code onMatchProps} is applied to the relationship on the match branch only, mirroring how
 * {@code createProps} is applied on the create branch - it is how a caller says "set these properties when the
 * relationship already existed". It is optional and defaults to an empty map, matching APOC's
 * {@code apoc.merge.relationship(startNode :: NODE, relationshipType :: STRING, identProps :: MAP, onCreateProps ::
 * MAP, endNode :: NODE, onMatchProps = {} :: MAP)}, whose six-argument form ArcadeDB used to reject outright
 * (issue #8103).
 * </p>
 * <p>
 * This is the key use case from issue #3256:
 * <pre>
 * UNWIND $batch AS row
 * MATCH (a), (b) WHERE elementId(a) = row.source_id AND elementId(b) = row.target_id
 * CALL merge.relationship(a, row.rel_type, {}, row.props, b)
 * YIELD rel
 * RETURN elementId(rel) as id
 * </pre>
 * </p>
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class MergeRelationship implements CypherProcedure {
  public static final String NAME = "merge.relationship";

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public int getMinArgs() {
    return 5;
  }

  /**
   * Six, not five: APOC's sixth parameter {@code onMatchProps} is now implemented, so the full-arity call is one this
   * procedure accepts (issue #8103). It stays optional - {@link #getMinArgs()} is unchanged - and an omitted slot
   * means "change nothing on match", which is what the five-argument form has always done.
   */
  @Override
  public int getMaxArgs() {
    return 6;
  }

  @Override
  public String getDescription() {
    return "Merges a relationship between two nodes. Creates the relationship if it doesn't exist.";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("rel");
  }

  @Override
  public boolean isWriteProcedure() {
    return true;
  }

  @Override
  @SuppressWarnings("unchecked")
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);

    // Extract arguments
    final Vertex startNode = extractVertex(args[0], "startNode");
    final String relType = extractString(args[1], "relType");
    final Map<String, Object> matchProps = extractMap(args[2], "matchProps");
    final Map<String, Object> storedMatchProps = MergeProperties.identifying(matchProps, getName(), "relationship");
    final Map<String, Object> rawCreateProps = extractMap(args[3], "createProps");
    final Vertex endNode = extractVertex(args[4], "endNode");
    // Empty whenever the caller used the five-argument form, which getMinArgs() still allows.
    final Map<String, Object> rawOnMatchProps = optionalMapArg(args, 5, "onMatchProps");

    final Database database = context.getDatabase();

    // Ensure edge type exists
    if (!database.getSchema().existsType(relType)) {
      Labels.requireUsableRelationshipTypeName(relType);
      // getOrCreate: two merges introducing the same relationship type concurrently both end with it (issue #10145)
      database.getSchema().getOrCreateEdgeType(relType);
    }

    // The vertex instances the row carries were loaded before the rows ahead of it applied their merges, and
    // appending an edge rewrites the edge-list head pointer of BOTH endpoints - out on the start, in on the
    // end. Everything below reads those pointers: the existence check missed an edge a previous row had
    // already created and merged a duplicate, and appending against a stale head fails outright with
    // "Edge list IN head of vertex ... changed by a concurrent transaction" (issue #7174). Re-read both,
    // exactly as MergeStep does for the anchor of a MERGE clause (issue #6461).
    final Vertex latestStartNode = CypherVertexReload.latest(database, startNode);
    final Vertex latestEndNode = CypherVertexReload.latest(database, endNode);

    // Try to find existing relationship matching the criteria
    final Object existing = findMatchingEdges(latestStartNode, latestEndNode, relType, matchProps);

    if (existing instanceof Edge existingEdge)
      // Return the existing relationship, after applying onMatchProps to it - the match branch's counterpart of the
      // createProps applied below.
      // Each map is brought to stored values on the branch that uses it only, as ON CREATE SET and ON MATCH SET are
      return createResultStream(applyOnMatchProps(existingEdge, MergeProperties.toMatch(rawOnMatchProps)));

    if (existing != null) {
      // Parallel relationships that all match: each one is a row and takes onMatchProps, as the rows of a MERGE do. The
      // matches were collected before the first write, so no edge list is walked while its edges are being saved
      final List<Edge> existingEdges = (List<Edge>) existing;
      final Map<String, Object> onMatchProps = MergeProperties.toMatch(rawOnMatchProps);
      final List<Result> rows = new ArrayList<>(existingEdges.size());
      for (final Edge existingEdge : existingEdges) {
        final ResultInternal row = new ResultInternal();
        row.setProperty("rel", applyOnMatchProps(existingEdge, onMatchProps));
        rows.add(row);
      }
      return rows.stream();
    }

    // Create new relationship with both matchProps and createProps. A map the create branch cannot store refuses the call before the edge is made
    final Map<String, Object> createProps = MergeProperties.toCreate(rawCreateProps);
    // The edge is created with its properties in one save (issue #15443): created bare and then updated, it was refused on a
    // partitioned edge type (the update changes the key of a stored record) and on a MANDATORY property (the create has none).
    // createProps are applied after matchProps, so they win on a property both name
    final Map<String, Object> properties = new LinkedHashMap<>();
    if (storedMatchProps != null)
      properties.putAll(storedMatchProps);
    if (createProps != null)
      properties.putAll(createProps);
    final MutableEdge newEdge = latestStartNode.newEdge(relType, latestEndNode, properties);

    // The match above read an edge list a concurrent merge may be appending the same relationship to (#11482)
    final TransactionContext tx = ((DatabaseInternal) database).getTransactionIfExists();
    if (tx != null)
      tx.addMergedEdgeBetweenExistingNodes(latestStartNode.getIdentity(), latestEndNode.getIdentity(), newEdge.getTypeName(), matchProps);

    return createResultStream(newEdge);
  }

  /**
   * Applies {@code onMatchProps} to the relationship the merge matched and returns the instance the caller should
   * see - the saved mutable edge when anything was written, the argument itself otherwise.
   * <p>
   * A {@code null} or empty map writes nothing, so the five-argument form and an explicit {@code {}} both leave the
   * matched relationship exactly as it was rather than paying for a no-op record update. APOC applies this map on
   * the match branch only, which is why the create branch below does not consult it (issue #8103).
   * <p>
   * An edge of a {@code LIGHTWEIGHT} type has no record and therefore no properties, so there is nothing to apply
   * the map to. {@code ImmutableLightEdge.modify()} does refuse, but names neither this procedure nor the argument that
   * asked for the write, so the refusal is raised here instead. The create branch already refuses the same configuration
   * with the same exception type, from {@code MutableLightEdge.set()}: a caller mistake, 400 over HTTP (issue #12871).
   */
  private Edge applyOnMatchProps(final Edge existingEdge, final Map<String, Object> onMatchProps) {
    if (onMatchProps == null || onMatchProps.isEmpty())
      return existingEdge;

    if (existingEdge instanceof LightEdge)
      throw new IllegalArgumentException(getName() + "(): edge type '" + existingEdge.getTypeName()
          + "' is declared LIGHTWEIGHT, so its edges cannot have properties and onMatchProps cannot be applied");

    final MutableEdge mutableEdge = existingEdge.modify();
    // onMatchProps are constants, not computed from the edge read above: nothing for the stale-read refusal (#8610)
    mutableEdge.clearBasedOnStaleRead();
    for (final Map.Entry<String, Object> entry : onMatchProps.entrySet()) {
      // SET r += {k: null} removes the property
      if (entry.getValue() == null)
        mutableEdge.remove(entry.getKey());
      else
        mutableEdge.set(entry.getKey(), entry.getValue());
    }
    mutableEdge.save();

    return mutableEdge;
  }

  /**
   * Finds the existing edges between startNode and endNode with the given type that match all the specified properties.
   *
   * @return {@code null} when no edge matches, the {@link Edge} when exactly one does - the usual case, answered without
   * allocating a list - and a {@code List<Edge>} of them when several parallel edges match (issue #14168)
   */
  private Object findMatchingEdges(final Vertex startNode, final Vertex endNode,
                                   final String relType, final Map<String, Object> matchProps) {
    Edge first = null;
    List<Edge> all = null;
    // startNode must be the re-read instance, not the one the row carries - see execute() (issue #7174).
    for (final Edge edge : startNode.getEdges(Vertex.DIRECTION.OUT, relType)) {
      try {
        // Check if edge connects to the endNode
        if (!edge.getIn().equals(endNode.getIdentity()))
          continue;

        // Check if all matchProps match
        boolean allMatch = true;
        if (matchProps != null)
          for (final Map.Entry<String, Object> entry : matchProps.entrySet()) {
            final Object matchValue = entry.getValue();

            // A value is compared the way a MATCH compares an inline property, so a stored FLOAT or INTEGER is found by the
            // DOUBLE or LONG a query supplies instead of creating a duplicate (issue #9693), a declared property by what the
            // same value was stored as (issues #9695, #9794), and a legacy temporal text by its temporal (issue #9806)
            if (!InlineProperties.matchesProperty(edge, entry.getKey(), matchValue)) {
              allMatch = false;
              break;
            }
          }

        if (!allMatch)
          continue;

        if (first == null)
          first = edge;
        else {
          if (all == null) {
            all = new ArrayList<>();
            all.add(first);
          }
          all.add(edge);
        }
      } catch (final RecordNotFoundException e) {
        GhostEdgeReporter.reportSkipped(e);
      }
    }

    return all != null ? all : first;
  }

  private Stream<Result> createResultStream(final Edge edge) {
    final ResultInternal result = new ResultInternal();
    result.setProperty("rel", edge);
    return Stream.of(result);
  }

  private Vertex extractVertex(final Object arg, final String paramName) {
    if (arg == null)
      throw new IllegalArgumentException(getName() + "(): " + paramName + " cannot be null");

    if (!(arg instanceof Vertex))
      throw new IllegalArgumentException(
          getName() + "(): " + paramName + " must be a node, got " + arg.getClass().getSimpleName());

    return (Vertex) arg;
  }

  private String extractString(final Object arg, final String paramName) {
    if (arg == null)
      throw new IllegalArgumentException(getName() + "(): " + paramName + " cannot be null");

    return arg.toString();
  }

  @SuppressWarnings("unchecked")
  private Map<String, Object> extractMap(final Object arg, final String paramName) {
    if (arg == null)
      return null;

    if (!(arg instanceof Map))
      throw new IllegalArgumentException(
          getName() + "(): " + paramName + " must be a map, got " + arg.getClass().getSimpleName());

    return (Map<String, Object>) arg;
  }
}
