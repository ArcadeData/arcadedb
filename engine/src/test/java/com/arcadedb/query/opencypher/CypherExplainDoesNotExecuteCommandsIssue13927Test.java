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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13927: an EXPLAIN of a schema or user command was dispatched to the executor that runs it, so {@code EXPLAIN CREATE INDEX} created the
 * index, {@code EXPLAIN DROP INDEX} dropped it and {@code EXPLAIN CREATE USER} created the user, and the answer carried no plan. Neo4j answers a plan
 * and changes nothing.
 */
class CypherExplainDoesNotExecuteCommandsIssue13927Test extends TestHelper {
  @Test
  void anExplainOfASchemaCommandChangesNoSchema() {
    database.command("opencypher", "CREATE INDEX keep_ix FOR (n:Keep) ON (n.a)").close();
    database.command("opencypher", "CREATE CONSTRAINT keep_cs FOR (n:Keep) REQUIRE n.b IS UNIQUE").close();

    for (final String statement : new String[] { "EXPLAIN CREATE INDEX new_ix FOR (n:Fresh) ON (n.a)",
        "EXPLAIN CREATE CONSTRAINT new_cs FOR (n:Fresh) REQUIRE n.b IS UNIQUE", "EXPLAIN DROP INDEX keep_ix", "EXPLAIN DROP CONSTRAINT keep_cs" }) {
      try (final ResultSet rs = database.command("opencypher", statement)) {
        assertThat(rs.getExecutionPlan()).as(statement).isPresent();
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).as(statement).contains("not executed");
      }
    }

    assertThat(names("SHOW INDEXES YIELD name RETURN name")).contains("keep_ix").doesNotContain("new_ix");
    assertThat(names("SHOW CONSTRAINTS YIELD name RETURN name")).contains("keep_cs").doesNotContain("new_cs");
  }

  @Test
  void theCommandsStillRunWithoutExplain() {
    database.command("opencypher", "CREATE INDEX real_ix FOR (n:Real) ON (n.a)").close();
    assertThat(names("SHOW INDEXES YIELD name RETURN name")).contains("real_ix");
  }

  private java.util.List<String> names(final String query) {
    final java.util.List<String> names = new java.util.ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext())
        { final var row = rs.next(); names.add(row.getPropertyNames().contains("user") ? row.getProperty("user") : row.getProperty("name")); }
    }
    return names;
  }
}
