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

import com.arcadedb.database.Database;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.olap.ContractionHierarchy;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.graph.olap.GraphAnalyticalViewAutoCreate;
import com.arcadedb.graph.olap.GraphAnalyticalViewPersistence;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Returns an Result containing metadata regarding the graph analytical views.
 */
public class FetchFromSchemaGraphAnalyticalViewsStep extends AbstractFetchFromSchemaListStep {

  public FetchFromSchemaGraphAnalyticalViewsStep(final CommandContext context) {
    super(context);
  }

  @Override
  protected void fetchListing(final CommandContext context) {
    describeAll(context.getDatabase(), r -> {
      result.add(r);
      context.setVariable("current", r);
    });
  }

  /**
   * One row per view, ordered by name ignoring case: its definition, with the live figures (status, counts, memory) when it is
   * built. Shared with the Cypher procedure {@code db.analyticalView.list} (issue #11438), so both list the same figures.
   * <p>
   * The definition names only the types and the properties the user bound to the database may read.
   */
  public static void describeAll(final Database database, final Consumer<ResultInternal> sink) {
    final JSONObject extension = withAutomaticView(database,
        database.getSchema().getExtension(GraphAnalyticalViewPersistence.EXTENSION_KEY));
    if (extension != null) {
      final List<String> names = new ArrayList<>(extension.keySet());
      Collections.sort(names, String::compareToIgnoreCase);

      final SecurityDatabaseUser user = SecurityHelper.currentUser(database);
      // null for a user who reads every type: every property name is listed
      final Set<String> readableNames = SecurityHelper.canReadEveryType(database, user) ?
          null :
          SecurityHelper.readableNames(database, user);

      for (final String name : names) {
        final JSONObject gavDef = extension.getJSONObject(name);
        final ResultInternal r = new ResultInternal(database);

        r.setProperty("name", gavDef.getString("name"));
        r.setProperty("vertexTypes",
            SecurityHelper.readableTypeNames(database, user, jsonArrayToList(gavDef.getJSONArray("vertexTypes", null))));
        r.setProperty("edgeTypes",
            SecurityHelper.readableTypeNames(database, user, jsonArrayToList(gavDef.getJSONArray("edgeTypes", null))));
        r.setProperty("propertyFilter",
            retainNames(jsonArrayToList(gavDef.getJSONArray("propertyFilter", null)), readableNames));
        r.setProperty("edgePropertyFilter",
            retainNames(jsonArrayToList(gavDef.getJSONArray("edgePropertyFilter", null)), readableNames));
        r.setProperty("updateMode", gavDef.getString("updateMode", "OFF"));
        r.setProperty("compactionThreshold", gavDef.getInt("compactionThreshold", 10000));

        // Enrich with live stats from in-memory registry
        final GraphAnalyticalView liveView = GraphAnalyticalViewRegistry.get(database, name);
        // A view reopened with its CSR file is READY before anything is read from it (issue #10575): the row is asked for the
        // state of the view, so the restore is started, and the view reads BUILDING until its counts are the real ones. The
        // status is read before the snapshot is looked at: a snapshot is published before the READY that vouches for it
        if (liveView != null)
          liveView.startPendingRestore();
        final GraphAnalyticalView.Status liveStatus = liveView != null ? liveView.getStatus() : null;
        // Asked once: a first build can publish the snapshot meanwhile, and the figures are read only for the view found built here
        final boolean built = liveView != null && liveView.isBuilt();
        // The figures of the view describe the records it holds: listed only for a user who may read all of them, the rule
        // queries are answered from the view on
        if (built && !GraphTraversalProviderRegistry.isReadableByCurrentUser(database, liveView)) {
          r.setProperty("status", liveStatus.name());
          r.setProperty("nodeCount", 0);
          r.setProperty("edgeCount", 0);
          r.setProperty("memoryUsageBytes", 0L);
          r.setProperty("buildDurationMs", 0L);
        } else if (built) {
          r.setProperty("status", liveView.getStatus().name());
          r.setProperty("nodeCount", liveView.getNodeCount());
          r.setProperty("edgeCount", liveView.getEdgeCount());
          r.setProperty("memoryUsageBytes", liveView.getMemoryUsageBytes());
          r.setProperty("buildTimestamp", liveView.getBuildTimestamp());
          r.setProperty("buildDurationMs", liveView.getBuildDurationMs());
          final List<ContractionHierarchy> hierarchies = liveView.getContractionHierarchies();
          if (!hierarchies.isEmpty()) {
            final List<Map<String, Object>> hierarchyStats = new ArrayList<>(hierarchies.size());
            for (final ContractionHierarchy hierarchy : hierarchies)
              hierarchyStats.add(hierarchy.getStats());
            r.setProperty("contractionHierarchies", hierarchyStats);
          }
        } else {
          // A view whose background build failed has left the registry, which frees its name: the failure it recorded is
          // what tells this row FAILED, and why, apart from a view never built (issue #11011)
          final Throwable failure = liveView == null ? GraphAnalyticalViewRegistry.getFailure(database, name) : null;
          if (failure != null)
            r.setProperty("status", GraphAnalyticalView.Status.FAILED.name());
          else
            r.setProperty("status", liveStatus != null ? liveStatus.name() : "NOT_BUILT");
          r.setProperty("nodeCount", 0);
          r.setProperty("edgeCount", 0);
          r.setProperty("memoryUsageBytes", 0L);
          r.setProperty("buildDurationMs", 0L);
        }
        // Why the last build failed, the view still serving its previous snapshot (STALE) or holding none (FAILED)
        final Throwable buildError = liveView != null ? liveView.getBuildError() : GraphAnalyticalViewRegistry.getFailure(database, name);
        if (buildError != null)
          r.setProperty("buildError", GraphAnalyticalView.describeBuildError(buildError));

        sink.accept(r);
      }
    }
  }

  /** {@code list} without the names that are not in {@code retained}, or as it is when there is nothing to retain by. */
  private static List<String> retainNames(final List<String> list, final Set<String> retained) {
    return retained == null ? list : list.stream().filter(retained::contains).toList();
  }

  /**
   * The automatic view (arcadedb.gavAutoCreate, issue #11439) has no definition in the schema, which a reopen re-decides: it is
   * listed from the live view, so the heap it takes is visible like any other view's.
   */
  private static JSONObject withAutomaticView(final Database database, final JSONObject extension) {
    final JSONObject automatic = GraphAnalyticalViewAutoCreate.definitionOf(database);
    if (automatic == null)
      return extension;
    final JSONObject all = extension != null ? new JSONObject(extension.toString()) : new JSONObject();
    all.put(GraphAnalyticalViewAutoCreate.VIEW_NAME, automatic);
    return all;
  }

  private static List<String> jsonArrayToList(final JSONArray array) {
    if (array == null || array.length() == 0)
      return Collections.emptyList();
    final List<String> list = new ArrayList<>(array.length());
    for (int i = 0; i < array.length(); i++)
      list.add(array.getString(i));
    return list;
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    String result = spaces + "+ FETCH DATABASE METADATA GRAPH ANALYTICAL VIEWS";
    if (context.isProfiling()) {
      result += " (" + getCostFormatted() + ")";
    }
    return result;
  }

}
