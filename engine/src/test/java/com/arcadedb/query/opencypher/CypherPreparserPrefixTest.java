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

import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.QueryEngineManager;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for issue #13556: Neo4j's {@code CYPHER <version> [option=value ...]} preparser prefix, which
 * {@code @neo4j/graphql} puts before every statement, was a syntax error. It selects nothing in ArcadeDB and is dropped.
 * <p>
 * Also how the {@code EXPLAIN} and {@code PROFILE} keywords are recognised.
 */
class CypherPreparserPrefixTest extends TestHelper {
  private static final String[] PREFIXES = { "CYPHER 5\n", "CYPHER 5 ", "cypher 25\n", "CYPHER 5 runtime=slotted\n",
      "CYPHER planner=cost runtime=interpreted\n", "  CYPHER 5\n\n", "// c\nCYPHER 5\n", "CYPHER 5\n// c\n", "CYPHER\n5\n",
      "CYPHER 5\nCYPHER runtime=interpreted\n", "CYPHER runtime=slotted CYPHER 25 ",
      // whitespace and comments may separate every token of the prefix, the = of an option included
      "CYPHER 5 runtime = slotted ", "CYPHER 5 runtime= slotted ", "CYPHER 5 runtime =slotted ",
      "CYPHER 5 CYPHER /* c */ runtime=slotted ", "CYPHER /* c */ 5 ", "CYPHER 5 /* c */ ", "CYPHER 5 runtime=slotted /* c */ planner=idp ",
      // a comment ends a token as whitespace does
      "CYPHER/* c */5 ", "CYPHER// c\n5 ", "CYPHER 5 runtime=slotted/* c */", "CYPHER 5 runtime=slotted// c\n" };

  @Test
  void prefixedQueryAndCommandRunAsTheStatementItPrefixes() {
    database.getSchema().createVertexType("Person");
    database.transaction(() -> database.command("opencypher", "CREATE (:Person {name: 'a'})").close());

    for (final String prefix : PREFIXES) {
      try (final ResultSet rs = database.query("opencypher", prefix + "MATCH (p:Person) RETURN p.name AS name")) {
        assertThat(rs.next().<String>getProperty("name")).as(prefix).isEqualTo("a");
      }
      try (final ResultSet rs = database.command("opencypher", prefix + "UNWIND [1, 2] AS i RETURN i ORDER BY i")) {
        assertThat(rs.next().<Number>getProperty("i").intValue()).as(prefix).isEqualTo(1);
        assertThat(rs.next().<Number>getProperty("i").intValue()).as(prefix).isEqualTo(2);
      }
    }
  }

  @Test
  void prefixedWriteAndSchemaStatementsRun() {
    database.getSchema().createVertexType("Movie");
    database.transaction(() -> database.command("opencypher", "CYPHER 5\nCREATE (:Movie {id: 1})").close());
    try (final ResultSet rs = database.query("opencypher", "CYPHER 5 MATCH (m:Movie) RETURN count(m) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(1);
    }
    database.command("opencypher", "CYPHER 5\nCREATE INDEX IF NOT EXISTS FOR (m:Movie) ON (m.id)").close();
    assertThat(database.getSchema().getType("Movie").getAllIndexes(true)).isNotEmpty();
  }

  @Test
  void explainAndProfileFollowThePrefix() {
    database.getSchema().createVertexType("Person");
    database.transaction(() -> database.command("opencypher", "CREATE (:Person {name: 'a'})").close());
    try (final ResultSet rs = database.command("opencypher", "CYPHER 5\nEXPLAIN MATCH (p:Person) RETURN p.name")) {
      assertThat(rs.next().<Object>getProperty("executionPlan")).isNotNull();
    }
    // @neo4j/graphql's TCK check sends EXPLAIN in front of the statement it generated, prefix and all
    try (final ResultSet rs = database.command("opencypher", "EXPLAIN CYPHER 5\nMATCH (p:Person) RETURN p.name")) {
      assertThat(rs.next().<Object>getProperty("executionPlan")).isNotNull();
    }
    try (final ResultSet rs = database.command("opencypher", "CYPHER 5\nPROFILE MATCH (p:Person) RETURN p.name AS name")) {
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("a");
    }
  }

  @Test
  void prefixIsRecognisedOnlyAsAWholeLeadingWord() {
    final String plain = "MATCH (n) RETURN n";
    assertThat(OpenCypherQueryEngine.stripCypherPreparser(plain)).isSameAs(plain);
    assertThat(OpenCypherQueryEngine.stripCypherPreparser("CYPHERX 5 RETURN 1")).isEqualTo("CYPHERX 5 RETURN 1");
    assertThat(OpenCypherQueryEngine.stripCypherPreparser("CYPHER")).isEqualTo("CYPHER");
    assertThat(OpenCypherQueryEngine.stripCypherPreparser("CYPHER 5\nRETURN 1")).isEqualTo("RETURN 1");
    assertThat(OpenCypherQueryEngine.stripCypherPreparser("CYPHER 25 runtime=slotted RETURN 1")).isEqualTo("RETURN 1");
    assertThat(OpenCypherQueryEngine.stripCypherPreparser("CYPHER 5\nCYPHER runtime=interpreted\nRETURN 1")).isEqualTo("RETURN 1");
    assertThat(OpenCypherQueryEngine.stripCypherPreparser(null)).isNull();
  }

  @Test
  void commentsAfterThePrefixLeaveTheStatementTheEngineAnalyzesAsExplain() {
    assertThat(OpenCypherQueryEngine.stripCypherPreparser("CYPHER 5 /* c */ EXPLAIN RETURN 1")).isEqualTo("EXPLAIN RETURN 1");
    assertThat(OpenCypherQueryEngine.stripCypherPreparser("CYPHER 5 CYPHER /* c */ runtime=slotted RETURN 1 AS n"))
        .isEqualTo("RETURN 1 AS n");
  }

  @Test
  void aCommentEndsATokenOfThePrefix() {
    assertThat(OpenCypherQueryEngine.stripCypherPreparser("CYPHER/* c */5 RETURN 1")).isEqualTo("RETURN 1");
    assertThat(OpenCypherQueryEngine.stripCypherPreparser("CYPHER 5 runtime=slotted/* c */RETURN 1")).isEqualTo("RETURN 1");
    assertThat(OpenCypherQueryEngine.stripCypherPreparser("CYPHER runtime=slotted// c\nRETURN 1")).isEqualTo("RETURN 1");
    // a division is not a comment: the word is not a prefix, and the text is left to the parser
    assertThat(OpenCypherQueryEngine.stripCypherPreparser("CYPHER/5 RETURN 1")).isEqualTo("CYPHER/5 RETURN 1");
  }

  @Test
  void aPrefixedStatementIsClassifiedAsTheStatementItPrefixes() {
    database.getSchema().createVertexType("Movie");
    final QueryEngine engine = QueryEngineManager.getInstance().getEngine("opencypher", (DatabaseInternal) database);

    assertThat(engine.classifyDDL("CYPHER 5\nCREATE INDEX FOR (m:Movie) ON (m.id)")).isEqualTo(QueryEngine.DDLClassification.DDL);
    assertThat(engine.classifyDDL("CYPHER 5 runtime=slotted CREATE (:Movie {id: 1})")).isEqualTo(QueryEngine.DDLClassification.NOT_DDL);

    assertThat(engine.analyze("CYPHER 5\nMATCH (m:Movie) RETURN m").isIdempotent()).isTrue();
    assertThat(engine.analyze("CYPHER 5\nCREATE (:Movie {id: 1})").isIdempotent()).isFalse();
    assertThat(engine.analyze("CYPHER 5 PROFILE CREATE (:Movie {id: 1})").isIdempotent()).isFalse();
    assertThat(engine.analyze("PROFILE CYPHER 5 CREATE (:Movie {id: 1})").isIdempotent()).isFalse();
    assertThat(engine.analyze("CYPHER 5 EXPLAIN CREATE (:Movie {id: 1})").isIdempotent()).isTrue();
  }

  @Test
  void aPrefixedStatementDeclaresTheColumnsOfTheStatementItPrefixes() {
    database.getSchema().createVertexType("Movie");
    final DatabaseInternal db = (DatabaseInternal) database;

    assertThat(OpenCypherQueryEngine.declaredColumns(db, "CYPHER 5\nMATCH (m:Movie) RETURN m.id AS id, m AS movie"))
        .containsExactly("id", "movie");
    assertThat(OpenCypherQueryEngine.declaredColumns(db, "CYPHER 5 EXPLAIN MATCH (m:Movie) RETURN m.id AS id")).containsExactly("id");
    assertThat(OpenCypherQueryEngine.declaredColumns(db, "PROFILE CYPHER 5 runtime=slotted MATCH (m:Movie) RETURN m.id AS id"))
        .containsExactly("id");
    assertThat(OpenCypherQueryEngine.declaredColumns(db, "CYPHER 5\nCREATE (:Movie {id: 1})")).isNull();
  }

  @Test
  void aPrefixWithNoStatementIsASyntaxErrorNotAnException() {
    // a number is the version only right after CYPHER: Neo4j refuses CYPHER 5 5 RETURN 1
    assertThat(OpenCypherQueryEngine.stripCypherPreparser("CYPHER 5 5 RETURN 1")).isEqualTo("5 RETURN 1");
    for (final String text : new String[] { "CYPHER 5", "CYPHER 5 ", "CYPHER 5 /* c */", "CYPHER 5 // c", "CYPHER runtime = slotted",
        "CYPHER 5 5 RETURN 1" }) {
      assertThatThrownBy(() -> database.query("opencypher", text).close()).as(text).isInstanceOf(CommandParsingException.class);
      assertThatThrownBy(() -> database.command("opencypher", text).close()).as(text).isInstanceOf(CommandParsingException.class);
    }
  }

  /**
   * {@code EXPLAIN} and {@code PROFILE} are recognised whatever whitespace or comment separates them from the statement they wrap, as Neo4j
   * recognises them and as its manual writes them, on a line of their own.
   */
  private static final String[] PLAN_KEYWORD_SEPARATORS = { "\n", "\t", "\r\n", "  ", " \n ", "/* c */", "// c\n" };

  // Regression: #14355
  @Test
  void profileRunsTheStatementWhateverSeparatesIt() {
    for (final String separator : PLAN_KEYWORD_SEPARATORS)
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

  // Regression: #14355
  @Test
  void explainPlansTheStatementWithoutRunningIt() {
    database.getSchema().createVertexType("Plan14355");
    for (final String separator : PLAN_KEYWORD_SEPARATORS) {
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

  // Regression: #14355
  @Test
  void theStatementIsAnalyzedAsTheOneTheKeywordWraps() {
    database.getSchema().createVertexType("Plan14355");
    final DatabaseInternal db = (DatabaseInternal) database;
    final QueryEngine engine = QueryEngineManager.getInstance().getEngine("opencypher", db);

    for (final String separator : PLAN_KEYWORD_SEPARATORS) {
      assertThat(engine.analyze("EXPLAIN" + separator + "CREATE (:Plan14355 {x: 1})").isIdempotent()).as(separator).isTrue();
      assertThat(engine.analyze("PROFILE" + separator + "CREATE (:Plan14355 {x: 1})").isIdempotent()).as(separator).isFalse();
      assertThat(engine.analyze("PROFILE" + separator + "MATCH (n:Plan14355) RETURN n").isIdempotent()).as(separator).isTrue();
      assertThat(OpenCypherQueryEngine.declaredColumns(db, "PROFILE" + separator + "MATCH (n:Plan14355) RETURN n.x AS x"))
          .as(separator).containsExactly("x");
    }
  }

  // Regression: #14355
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
