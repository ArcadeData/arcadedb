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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.QuerySession;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13927: an EXPLAIN of a schema or user command was dispatched to the executor that runs it, so {@code EXPLAIN CREATE INDEX} created the
 * index, {@code EXPLAIN DROP INDEX} dropped it and {@code EXPLAIN CREATE USER} created the user, and the answer carried no plan. Neo4j answers a plan
 * and changes nothing. The same holds for every statement {@code command()} runs directly instead of planning: a SESSION statement and
 * SHOW INDEXES/CONSTRAINTS and SHOW PROCEDURES/FUNCTIONS.
 */
class CypherExplainDoesNotExecuteCommandsIssue13927Test extends TestHelper {
  private static final String[] SCHEMA_COMMANDS = { "EXPLAIN CREATE INDEX new_ix FOR (n:Fresh) ON (n.a)",
      "EXPLAIN CREATE CONSTRAINT new_cs FOR (n:Fresh) REQUIRE n.b IS UNIQUE", "EXPLAIN DROP INDEX keep_ix", "EXPLAIN DROP CONSTRAINT keep_cs" };

  @Test
  void anExplainOfASchemaCommandChangesNoSchema() {
    createTheSchemaToKeep();

    for (final String statement : SCHEMA_COMMANDS)
      try (final ResultSet rs = database.command("opencypher", statement)) {
        assertDescribedNotExecuted(rs, statement);
      }

    assertTheSchemaIsUnchanged();
  }

  /** {@code query()} answers the same plan as {@code command()}: an EXPLAIN is idempotent whatever it wraps. */
  @Test
  void anExplainOfASchemaCommandThroughQueryChangesNoSchema() {
    createTheSchemaToKeep();

    for (final String statement : SCHEMA_COMMANDS)
      try (final ResultSet rs = database.query("opencypher", statement)) {
        assertDescribedNotExecuted(rs, statement);
      }

    assertTheSchemaIsUnchanged();
  }

  /**
   * A user or transactions command is not handed to the security manager: in an embedded database, which has none, the bare
   * command is refused, and its EXPLAIN still answers a plan. The plan names the kind of the command and none of its arguments.
   */
  @ParameterizedTest
  @ValueSource(strings = { "EXPLAIN CREATE USER bob SET PASSWORD 'bob-pw-12345' CHANGE NOT REQUIRED", "EXPLAIN DROP USER alice",
      "EXPLAIN CREATE OR REPLACE USER alice SET PASSWORD 'other-pw-1234' CHANGE NOT REQUIRED", "EXPLAIN SHOW USERS",
      "EXPLAIN TERMINATE TRANSACTIONS 'tx-1'" })
  void anExplainOfAUserOrTransactionsCommandAnswersAPlan(final String statement) {
    try (final ResultSet rs = database.command("opencypher", statement)) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).as(statement).contains("ADMIN ").doesNotContain("pw-");
      assertDescribedNotExecuted(rs, statement);
    }
    try (final ResultSet rs = database.query("opencypher", statement)) {
      assertDescribedNotExecuted(rs, statement);
    }
  }

  @Test
  void anExplainOfASessionStatementLeavesTheSessionAsItIs() {
    final Map<String, Object> parameters = new HashMap<>();
    final boolean[] closed = new boolean[1];
    final QuerySession session = new QuerySession() {
      @Override
      public void setParameter(final String name, final Object value) {
        parameters.put(name, value);
      }

      @Override
      public Map<String, Object> getParameters() {
        return parameters;
      }

      @Override
      public void reset() {
        parameters.clear();
      }

      @Override
      public void close() {
        closed[0] = true;
      }
    };
    // Attached to this thread's database context, the way the server does for a request
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.init((DatabaseInternal) database);
    context.setQuerySession(session);
    try {
      database.command("opencypher", "SESSION SET $kept = 1").close();

      for (final String statement : new String[] { "EXPLAIN SESSION SET $added = 2", "EXPLAIN SESSION RESET", "EXPLAIN SESSION CLOSE" })
        try (final ResultSet rs = database.command("opencypher", statement)) {
          assertDescribedNotExecuted(rs, statement);
        }

      assertThat(parameters).containsOnlyKeys("kept");
      assertThat(closed[0]).isFalse();
    } finally {
      context.setQuerySession(null);
    }
  }

  @Test
  void anExplainOfAShowSchemaCommandAnswersAPlanAndNoRow() {
    createTheSchemaToKeep();

    for (final String statement : new String[] { "EXPLAIN SHOW INDEXES", "EXPLAIN SHOW CONSTRAINTS", "EXPLAIN SHOW PROCEDURES",
        "EXPLAIN SHOW FUNCTIONS" })
      try (final ResultSet rs = database.command("opencypher", statement)) {
        assertDescribedNotExecuted(rs, statement);
      }
  }

  @Test
  void theCommandsStillRunWithoutExplain() {
    database.command("opencypher", "CREATE INDEX real_ix FOR (n:Real) ON (n.a)").close();
    assertThat(names("SHOW INDEXES YIELD name RETURN name")).contains("real_ix");
  }

  private void createTheSchemaToKeep() {
    database.command("opencypher", "CREATE INDEX keep_ix FOR (n:Keep) ON (n.a)").close();
    database.command("opencypher", "CREATE CONSTRAINT keep_cs FOR (n:Keep) REQUIRE n.b IS UNIQUE").close();
  }

  private void assertTheSchemaIsUnchanged() {
    assertThat(names("SHOW INDEXES YIELD name RETURN name")).contains("keep_ix").doesNotContain("new_ix");
    assertThat(names("SHOW CONSTRAINTS YIELD name RETURN name")).contains("keep_cs").doesNotContain("new_cs");
    assertThat(database.getSchema().existsType("Fresh")).isFalse();
  }

  private static void assertDescribedNotExecuted(final ResultSet rs, final String statement) {
    assertThat(rs.getExecutionPlan()).as(statement).isPresent();
    assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).as(statement).contains("not executed");
    // The one row of an EXPLAIN is the plan itself: no row of the command
    assertThat(rs.next().getPropertyNames()).as(statement).containsExactlyInAnyOrder("executionPlan", "executionPlanAsString");
    assertThat(rs.hasNext()).as(statement).isFalse();
  }

  private List<String> names(final String query) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    return names;
  }
}
