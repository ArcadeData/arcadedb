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
package com.arcadedb.query.opencypher.paths;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.executor.CypherExecutionPlan;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.Map;

import static com.arcadedb.query.opencypher.query.OpenCypherQueryEngine.EXPLAIN;
import static com.arcadedb.query.opencypher.query.OpenCypherQueryEngine.PROFILE;

/**
 * Runs a statement on the legacy steps whatever the optimizer can plan (#15593). A test of a step names no shape the optimizer
 * refuses to reach it: the next shape moved to the optimizer would leave such a test green on the wrong path.
 * <p>
 * A test whose helpers take the text of any statement marks the ones for the steps with {@link #MARK}, a comment for the parser, and
 * runs them all through {@link #queryAsMarked}.
 */
public final class LegacySteps {
  /** Stands anywhere in a statement that is to run on the steps. */
  public static final String MARK = "/*steps*/ ";

  /**
   * The first clause of a statement whose MATCH clauses are all to run on the steps, for a statement that writes too: it hands on one
   * row, and leaves the planner in doubt about the names on it. The body of a subquery is planned on its own, and needs the clause too.
   * {@code LegacyStepsTest} fails when the optimizer plans what follows it.
   */
  public static final String FIRST_CLAUSE = "CALL abs(1) YIELD * ";

  private LegacySteps() {
  }

  public static ResultSet queryAsMarked(final Database database, final String query) {
    return queryAsMarked(database, query, Map.of());
  }

  /** The statement on the steps when it holds {@link #MARK}, as the engine runs it otherwise. */
  public static ResultSet queryAsMarked(final Database database, final String query, final Map<String, Object> parameters) {
    return query.contains(MARK) ? query(database, query, parameters) : database.query("opencypher", query, parameters);
  }

  public static ResultSet query(final Database database, final String query) {
    return query(database, query, Map.of());
  }

  /** A read on the steps. As in the engine, EXPLAIN or PROFILE may come first, and only without them the literals become parameters. */
  public static ResultSet query(final Database database, final String query, final Map<String, Object> parameters) {
    final DatabaseInternal internal = (DatabaseInternal) database;
    final boolean explain = OpenCypherQueryEngine.startsWithPlanKeyword(query, EXPLAIN);
    final boolean profile = OpenCypherQueryEngine.startsWithPlanKeyword(query, PROFILE);
    final String text = explain || profile ? OpenCypherQueryEngine.wrappedByPlanKeyword(query) : query;
    final var lookup = explain || profile ?
        internal.getCypherStatementCache().getAsWritten(text) :
        internal.getCypherStatementCache().getParameterized(text);
    final CypherStatement statement = lookup.statement().statement();
    if (!statement.isReadOnly())
      throw new IllegalArgumentException("a statement that writes: " + query);

    final CypherExecutionPlan plan = BothPaths.planOnTheSteps(internal, statement, lookup.mergeParameters(parameters), text);
    if (explain)
      return plan.explain();
    return profile ? plan.profile() : plan.execute();
  }
}
