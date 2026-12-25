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
package com.arcadedb.graph.olap;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.VertexType;
import com.arcadedb.serializer.json.JSONObject;

import java.util.logging.Level;

/**
 * Builds a Graph Analytical View automatically when a database opens (issue #11439), behind
 * {@link GlobalConfiguration#GAV_AUTO_CREATE}, off by default.
 * <p>
 * Only a small graph gets one: at least one edge, at most {@link GlobalConfiguration#GAV_AUTO_CREATE_MAX_EDGES} edges, and a
 * view estimated from the counts that fits {@link GlobalConfiguration#GAV_AUTO_CREATE_MAX_HEAP_PERCENT} of the heap. A database
 * that holds a view of its own, registered or only defined in the schema (a definition whose build failed is no longer
 * registered), is left alone: whoever created that view chose what to accelerate.
 * <p>
 * The view covers every type, copies no property and follows every commit ({@link GraphAnalyticalView.UpdateMode#SYNCHRONOUS}).
 * Its definition is not saved in the schema, so the decision is taken again at every open: a graph that grew past the limits,
 * or a database whose setting was turned off, opens without it. A CSR it persisted on close is reused on the next open when
 * nothing was committed in between, exactly as for a view created by hand. An open that ends without the automatic view,
 * whatever the reason, deletes that CSR: nothing would ever restore it.
 * <p>
 * {@code DROP GRAPH ANALYTICAL VIEW _auto} frees it only until the next open, where it is decided again; the setting is what
 * keeps a database without it.
 */
public final class GraphAnalyticalViewAutoCreate {
  /** Name of the automatic view. */
  public static final String VIEW_NAME = "_auto";

  /** Estimated heap per edge: its slot in the forward and in the backward neighbour arrays. */
  static final long BYTES_PER_EDGE              = 2L * Integer.BYTES;
  /**
   * Estimated heap per vertex for the node mapping: its position, plus its slots in the two BFS reordering permutations
   * ({@code oldToNew}, {@code newToOld}) every view with an edge holds, as {@link NodeIdMapping#getMemoryUsageBytes()} counts.
   */
  static final long BYTES_PER_VERTEX            = Long.BYTES + 2L * Integer.BYTES;
  /** Estimated heap per vertex and edge type: its forward and backward offsets in that type's CSR. */
  static final long BYTES_PER_VERTEX_EDGE_TYPE  = 2L * Integer.BYTES;

  private GraphAnalyticalViewAutoCreate() {
  }

  /**
   * Called once the views defined in the schema are restored on open. Never throws: a database opens with or without its
   * automatic view.
   *
   * @return the automatic view, being built or restored, or null when none was created
   */
  public static GraphAnalyticalView apply(final Database database) {
    try {
      return applyOrThrow(database);
    } catch (final Exception e) {
      LogManager.instance().log(GraphAnalyticalViewAutoCreate.class, Level.WARNING,
          "Cannot create the automatic Graph Analytical View of database '%s'", e, database.getName());
      return null;
    }
  }

  private static GraphAnalyticalView applyOrThrow(final Database database) {
    final GraphAnalyticalView view = createIfEligible(database);
    // An open that ends without the automatic view leaves the CSR it persisted on an earlier close with nothing to restore it:
    // the setting turned off, the graph grown past the limits, a view created by hand, every edge deleted. A view of the user
    // that happens to be called '_auto' keeps its file.
    if (view == null && !GraphAnalyticalViewPersistence.getDefinitions(database).containsKey(VIEW_NAME)
        && GraphAnalyticalViewRegistry.get(database, VIEW_NAME) == null)
      GraphAnalyticalViewCSRPersistence.delete(database, VIEW_NAME);
    return view;
  }

  private static GraphAnalyticalView createIfEligible(final Database database) {
    final ContextConfiguration configuration = database.getConfiguration();
    if (!configuration.getValueAsBoolean(GlobalConfiguration.GAV_AUTO_CREATE))
      return null;

    if (!GraphAnalyticalViewPersistence.getDefinitions(database).isEmpty() || !GraphAnalyticalViewRegistry.getAll(database)
        .isEmpty()) {
      LogManager.instance().log(GraphAnalyticalViewAutoCreate.class, Level.FINE,
          "Database '%s' has Graph Analytical Views of its own: no automatic view", database.getName());
      return null;
    }

    long vertices = 0;
    long edges = 0;
    int edgeTypes = 0;
    for (final DocumentType type : database.getSchema().getTypes()) {
      if (type instanceof EdgeType) {
        edges += database.countType(type.getName(), false);
        edgeTypes++;
      } else if (type instanceof VertexType)
        vertices += database.countType(type.getName(), false);
    }

    final String name = database.getName();
    if (edges == 0) {
      LogManager.instance().log(GraphAnalyticalViewAutoCreate.class, Level.FINE,
          "Database '%s' holds no edge: no automatic Graph Analytical View", name);
      return null;
    }

    final long maxEdges = configuration.getValueAsLong(GlobalConfiguration.GAV_AUTO_CREATE_MAX_EDGES);
    if (edges > maxEdges) {
      LogManager.instance().log(GraphAnalyticalViewAutoCreate.class, Level.INFO,
          "Database '%s' holds %d edges, more than %s=%d: no automatic Graph Analytical View", name, edges,
          GlobalConfiguration.GAV_AUTO_CREATE_MAX_EDGES.getKey(), maxEdges);
      return null;
    }

    final long estimated = estimateBytes(vertices, edges, edgeTypes);
    final long budget = budgetBytes(configuration.getValueAsInteger(GlobalConfiguration.GAV_AUTO_CREATE_MAX_HEAP_PERCENT),
        Runtime.getRuntime().maxMemory());
    if (estimated > budget) {
      LogManager.instance().log(GraphAnalyticalViewAutoCreate.class, Level.INFO,
          "Database '%s': the automatic Graph Analytical View would take about %d bytes, more than the budget of %d bytes (%s): not created",
          name, estimated, budget, GlobalConfiguration.GAV_AUTO_CREATE_MAX_HEAP_PERCENT.getKey());
      return null;
    }

    final GraphAnalyticalView view = GraphAnalyticalView.builder(database)//
        .withName(VIEW_NAME)//
        .withProperties()// topology only: the columns are what grows with the data copied
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS)//
        .skipPersistence()//
        .restoreFromDiskOrBuildAsync();

    LogManager.instance().log(GraphAnalyticalViewAutoCreate.class, Level.INFO,
        "Database '%s': automatic Graph Analytical View '%s' created (%d vertices, %d edges, about %d bytes)", name, VIEW_NAME,
        vertices, edges, estimated);
    return view;
  }

  /**
   * The definition of the automatic view the database holds, as the schema would store it, for the listings that read the
   * definitions ({@code schema:graphAnalyticalViews}, {@code db.analyticalView.list}); null when it holds none, or when the
   * name belongs to a view defined in the schema.
   */
  public static JSONObject definitionOf(final Database database) {
    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, VIEW_NAME);
    if (view == null || GraphAnalyticalViewPersistence.getDefinitions(database).containsKey(VIEW_NAME))
      return null;
    return GraphAnalyticalViewPersistence.toJSON(view);
  }

  static long estimateBytes(final long vertices, final long edges, final int edgeTypes) {
    return edges * BYTES_PER_EDGE + vertices * (BYTES_PER_VERTEX + edgeTypes * BYTES_PER_VERTEX_EDGE_TYPE);
  }

  static long budgetBytes(final int heapPercent, final long maxHeapBytes) {
    if (heapPercent <= 0)
      return 0;
    return maxHeapBytes / 100 * Math.min(heapPercent, 100);
  }
}
