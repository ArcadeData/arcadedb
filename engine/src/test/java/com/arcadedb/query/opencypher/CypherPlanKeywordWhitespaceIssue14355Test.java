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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.QueryEngineManager;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14355: {@code EXPLAIN} and {@code PROFILE} are recognised whatever whitespace (a newline, a tab, a CRLF) or comment
 * separates them from the statement they wrap, as Neo4j recognises them and as its manual writes them, on a line of their own. Only
 * a plain space used to be recognised, and the keyword was otherwise handed to the parser: a syntax error.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherPlanKeywordWhitespaceIssue14355Test extends TestHelper {
  private static final String[] SEPARATORS = { "\n", "\t", "\r\n", "  ", " \n ", "/* c */", "// c\n" };

  @Test
  void profileRunsTheStatementWhateverSeparatesIt() {
    for (final String separator : SEPARATORS)
      for (final String text : new String[] { "PROFILE" + separator + "RETURN 1 AS x", "profile" + separator + "RETURN 1 AS x",
          "CYPHER 5\nPROFILE" + separator + "RETURN 1 AS x" }) {
        try (final ResultSet rs = database.query("opencypher", text)) {
          assertThat(rs.next().<Number>getProperty("x").intValue()).as(text).isEqualTo(1);
          assertThat(rs.getExecutionPlan()).as(text).isPresent();
        }
        try (final ResultSet rs = database.command("opencypher", text)) {
          assertThat(rs.next().<Number>getProperty("x").intValue()).as(text).isEqualTo(1);
          assertThat(rs.getExecutionPlan()).as(text).isPresent();
        }
      }
  }

  @Test
  void explainPlansTheStatementWithoutRunningIt() {
    database.getSchema().createVertexType("Plan14355");
    for (final String separator : SEPARATORS) {
      final String text = "EXPLAIN" + separator + "CREATE (:Plan14355 {x: 1})";
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", text)) {
          final Result row = rs.next();
          assertThat(row.<Object>getProperty("executionPlan")).as(text).isNotNull();
        }
      });
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN" + separator + "MATCH (n:Plan14355) RETURN n")) {
        assertThat(rs.next().<Object>getProperty("executionPlan")).as(separator).isNotNull();
      }
    }
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Plan14355) RETURN count(n) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(0L);
    }
  }

  @Test
  void theStatementIsAnalyzedAsTheOneTheKeywordWraps() {
    database.getSchema().createVertexType("Plan14355");
    final DatabaseInternal db = (DatabaseInternal) database;
    final QueryEngine engine = QueryEngineManager.getInstance().getEngine("opencypher", db);

    for (final String separator : SEPARATORS) {
      assertThat(engine.analyze("EXPLAIN" + separator + "CREATE (:Plan14355 {x: 1})").isIdempotent()).as(separator).isTrue();
      assertThat(engine.analyze("PROFILE" + separator + "CREATE (:Plan14355 {x: 1})").isIdempotent()).as(separator).isFalse();
      assertThat(engine.analyze("PROFILE" + separator + "MATCH (n:Plan14355) RETURN n").isIdempotent()).as(separator).isTrue();
      assertThat(OpenCypherQueryEngine.declaredColumns(db, "PROFILE" + separator + "MATCH (n:Plan14355) RETURN n.x AS x"))
          .as(separator).containsExactly("x");
    }
  }

  @Test
  void onlyTheWholeKeywordIsAPlanKeyword() {
    assertThat(OpenCypherQueryEngine.startsWithPlanKeyword("EXPLAIN\nRETURN 1", "EXPLAIN")).isTrue();
    assertThat(OpenCypherQueryEngine.startsWithPlanKeyword("explain\tRETURN 1", "EXPLAIN")).isTrue();
    assertThat(OpenCypherQueryEngine.startsWithPlanKeyword("PROFILE/* c */RETURN 1", "PROFILE")).isTrue();
    assertThat(OpenCypherQueryEngine.startsWithPlanKeyword("PROFILE", "PROFILE")).isFalse();
    assertThat(OpenCypherQueryEngine.startsWithPlanKeyword("PROFILEX RETURN 1", "PROFILE")).isFalse();
    assertThat(OpenCypherQueryEngine.startsWithPlanKeyword("PROFILE/2", "PROFILE")).isFalse();
    assertThat(OpenCypherQueryEngine.startsWithPlanKeyword("PROFILE RETURN 1", "EXPLAIN")).isFalse();
  }
}
