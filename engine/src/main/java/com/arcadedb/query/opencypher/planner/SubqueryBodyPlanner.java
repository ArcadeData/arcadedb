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
package com.arcadedb.query.opencypher.planner;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.GraphTraversalProviderRegistry.ViewsPassedOver;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.query.CypherPlanCache;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.opencypher.query.WithoutKeyIndexes;

import java.util.Map;
import java.util.Set;

/**
 * Plans the MATCH clauses of a subquery body, {@code CALL { }}, {@code EXISTS { }}, {@code COUNT { }} or {@code COLLECT { }}
 * (#15593). A body is planned when it first runs, as only then the names of the row it starts from are
 * known, and its plan is kept in the plan cache of the database for the next executions of the statement: planning costs more than a
 * body that runs for one row. The rules of the cache are the ones of the plan of a statement ({@link OpenCypherQueryEngine}). The
 * types the body reads were asked for with those of the enclosing statement.
 */
public class SubqueryBodyPlanner {
  public static final SubqueryBodyPlanner DEFAULT = new SubqueryBodyPlanner();

  /** For a statement whose own plan is not cached, such as a bulk text: a plan in the cache would keep its parsed text there. */
  static final SubqueryBodyPlanner UNCACHED = new SubqueryBodyPlanner() {
    @Override
    public PhysicalPlan plan(final DatabaseInternal database, final CypherStatement body, final Map<String, Object> parameters,
        final Set<String> seedNames, final boolean seedsGlobal, final boolean readsViews) {
      return planNow(database, body, parameters, seedNames, seedsGlobal, readsViews);
    }
  };

  protected SubqueryBodyPlanner() {
  }

  /**
   * @param seedNames   the names the row the body starts from holds
   * @param seedsGlobal whether a WITH of the body that does not list them leaves them readable
   * @param readsViews  false for a body in a branch of a UNION next to one that writes: no hop of it reads a Graph Analytical View
   *
   * @return the plans of its runs of MATCH clauses, never null: a run with no plan in it stays on the steps
   */
  public PhysicalPlan plan(final DatabaseInternal database, final CypherStatement body, final Map<String, Object> parameters,
      final Set<String> seedNames, final boolean seedsGlobal, final boolean readsViews) {
    final CypherPlanCache cache = database.getCypherPlanCache();
    // Read before the views are asked for: registering one invalidates the cache too
    final long planningEpoch = cache.getInvalidationEpoch();
    final boolean withoutViews = !readsViews || GraphTraversalProviderRegistry.isAnyProviderWithheld(database);
    if (WithoutKeyIndexes.isActive() || !withoutViews && GraphTraversalProviderRegistry.isWithheldFromCurrentUser(database))
      return planNow(database, body, parameters, seedNames, seedsGlobal, readsViews);

    final KnownLabels labels = KnownLabels.of(database, body, parameters);
    final PhysicalPlan cached = cache.getBody(body, seedNames, seedsGlobal, withoutViews, labels);
    if (cached != null && !cached.readsAnUnavailableView() && !cached.passesOverAReadyView()
        && cached.isSharedWithCurrentUser(database))
      return cached;

    try (final ViewsPassedOver passedOver = GraphTraversalProviderRegistry.recordViewsPassedOver()) {
      final PhysicalPlan plan = planNow(database, body, parameters, seedNames, seedsGlobal, readsViews);
      if (plan.isSharedWithCurrentUser(database)) {
        plan.setViewsPassedOver(passedOver.getViews());
        cache.putBody(body, seedNames, seedsGlobal, withoutViews, labels, plan, planningEpoch);
      }
      return plan;
    }
  }

  /**
   * The plan of a part of a count over patterns that share nothing, which starts from no row. It is not cached: the statement of a part
   * is made again for each execution, so a plan left in the cache would never be found again.
   */
  public PhysicalPlan planCountPart(final DatabaseInternal database, final CypherStatement part, final Map<String, Object> parameters,
      final boolean readsViews) {
    return planNow(database, part, parameters, Set.of(), false, readsViews);
  }

  protected final PhysicalPlan planNow(final DatabaseInternal database, final CypherStatement body, final Map<String, Object> parameters,
      final Set<String> seedNames, final boolean seedsGlobal, final boolean readsViews) {
    return new CypherExecutionPlanner(database, body, parameters, OpenCypherQueryEngine.getExpressionEvaluator()).planAsBody(seedNames,
        seedsGlobal, readsViews);
  }
}
