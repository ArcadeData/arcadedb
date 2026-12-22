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
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.optimizer.OptimizerDecline;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;

import java.util.Map;

/**
 * Hears every openCypher plan decision: which path a statement's MATCH clauses take and why, and every plan built without the
 * optimizer gate (#15724). For tests and diagnosis, not an API: nothing in production installs one, and with none installed a plan
 * pays one volatile read. The both-paths harness and the route census of the convergence of the two paths (#15593) are built on it.
 */
public interface CypherPlanningObserver {

  /**
   * A statement was planned through the gate. {@code route} is the gate's reason for the legacy path, {@code decline} the optimizer's
   * reason for having no plan; both are null when {@code physicalPlan} is not, and when the optimizer failed ({@code optimizerFailed}).
   * A statement planned by its runs of MATCH clauses (#15769) has the plan of its runs, {@link PhysicalPlan#hasSegments()}, when the
   * optimizer planned at least one of them, and the gate's route otherwise; {@link #segmentRouted} told the route of each run before.
   */
  void routed(DatabaseInternal database, CypherStatement statement, Map<String, Object> parameters, String queryText,
      LegacyRoute route, OptimizerDecline decline, boolean optimizerFailed, PhysicalPlan physicalPlan);

  /**
   * One run of MATCH clauses of a statement planned by its runs (#15769) was planned: {@code route} is why it stays on the steps,
   * {@code decline} why the optimizer it was given to had no plan for it; both are null when the optimizer planned it. A run the
   * optimizer throws on is not heard: a run given to the optimizer has no fallback, so what it throws is the answer to the statement.
   */
  default void segmentRouted(final CypherStatement statement, final String queryText, final MatchSegment segment,
      final LegacyRoute route, final OptimizerDecline decline) {
  }

  /** A plan was built without the gate, so its MATCH clauses run on the legacy path. */
  void plannedWithoutGate(GatelessPlan site, CypherStatement statement);

  /** Installs the observer, or removes it with null. */
  static void install(final CypherPlanningObserver observer) {
    PlanningObserverHolder.observer = observer;
  }

  /** The installed observer, null when there is none. */
  static CypherPlanningObserver installed() {
    return PlanningObserverHolder.observer;
  }

  /** Tells the installed observer, if any, of a plan built without the gate. */
  static void notifyPlannedWithoutGate(final GatelessPlan site, final CypherStatement statement) {
    final CypherPlanningObserver observer = PlanningObserverHolder.observer;
    if (observer != null)
      observer.plannedWithoutGate(site, statement);
  }
}
