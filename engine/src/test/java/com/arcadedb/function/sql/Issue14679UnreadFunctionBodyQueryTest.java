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
package com.arcadedb.function.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.function.java.JavaClassFunctionLibraryDefinition;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14679: the classification of #14618 reads the body of a SQL library function, but not a JavaScript body. Such a body can
 * write through the database it reaches, so a call to it counts as a write: {@code query()} refuses a statement that calls it, and
 * {@code command()} still runs it. A Java method the application registered is not counted.
 */
class Issue14679UnreadFunctionBodyQueryTest extends TestHelper {

  @BeforeEach
  void createTypeAndFunctions() {
    database.getSchema().createDocumentType("Item");
    database.command("sql",
        "DEFINE FUNCTION js14679.add \"database.command('sql', 'INSERT INTO Item SET n = 2'); return 1;\" LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION js14679.twice \"return n * 2;\" PARAMETERS [n] LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION sql14679.viaJs \"SELECT `js14679.add`() AS r\" LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION sql14679.count \"SELECT count(*) AS c FROM Item\" LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION cy14679.thrice \"RETURN $n * 3 AS r\" PARAMETERS [n] LANGUAGE cypher");
  }

  @Test
  void aJavaScriptFunctionThatWritesIsRefusedByQuery() {
    assertThatThrownBy(() -> database.query("sql", "SELECT `js14679.add`() AS r")).isInstanceOf(QueryNotIdempotentException.class);
    assertThatThrownBy(() -> database.query("sqlscript", "SELECT `js14679.add`() AS r;"))
        .isInstanceOf(QueryNotIdempotentException.class);
    assertThat(database.countType("Item", true)).isZero();

    // command() runs it, as before
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "SELECT `js14679.add`() AS r")) {
        assertThat(rs.next().<Number>getProperty("r").intValue()).isEqualTo(1);
      }
    });
    assertThat(database.countType("Item", true)).isEqualTo(1);
  }

  @Test
  void aJavaScriptFunctionIsRefusedByQueryEvenWhenItOnlyComputes() {
    // Nothing tells a pure JavaScript body from one that writes before it runs
    assertThatThrownBy(() -> database.query("sql", "SELECT `js14679.twice`(21) AS r")).isInstanceOf(QueryNotIdempotentException.class);
    try (final ResultSet rs = database.command("sql", "SELECT `js14679.twice`(21) AS r")) {
      assertThat(rs.next().<Number>getProperty("r").intValue()).isEqualTo(42);
    }
  }

  @Test
  void aSqlFunctionThatCallsAJavaScriptFunctionIsRefusedByQuery() {
    assertThatThrownBy(() -> database.query("sql", "SELECT `sql14679.viaJs`() AS r")).isInstanceOf(QueryNotIdempotentException.class);
    assertThat(database.countType("Item", true)).isZero();
  }

  @Test
  void aJavaMethodTheApplicationRegisteredIsStillAQuery() throws Exception {
    database.getSchema().registerFunctionLibrary(new JavaClassFunctionLibraryDefinition("width14679", Twice.class));
    try (final ResultSet rs = database.query("sql", "SELECT `width14679.twice`(5) AS v")) {
      assertThat(rs.next().<Number>getProperty("v").intValue()).isEqualTo(10);
    } finally {
      database.getSchema().unregisterFunctionLibrary("width14679");
    }
  }

  @Test
  void sqlAndCypherFunctionsThatReadAreStillQueries() {
    try (final ResultSet rs = database.query("sql", "SELECT `sql14679.count`() AS r")) {
      assertThat(rs.next().<Number>getProperty("r").longValue()).isZero();
    }
    // A Cypher body runs through query(), which refuses a write
    try (final ResultSet rs = database.query("sql", "SELECT `cy14679.thrice`(5) AS r")) {
      assertThat(rs.next().<Number>getProperty("r").intValue()).isEqualTo(15);
    }
  }

  @Test
  void aCallInsideTheConditionOfEvalIsRefusedToo() {
    // The text of eval() is parsed when it runs, after the statement around it was classified
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT eval('`js14679.add`() = 1') AS v")) {
        rs.next();
      }
    }).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("cannot contain a statement that writes");
    assertThat(database.countType("Item", true)).isZero();
  }

  @Test
  void aFunctionNamedByTheAstarOptionIsRefusedToo() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("Link");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Node").set("name", "a").save();
      final MutableVertex b = database.newVertex("Node").set("name", "b").save();
      a.newEdge("Link", b).set("weight", 1.0).save();
    });
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sql",
          "SELECT expand(astar((SELECT FROM Node WHERE name = 'a'), (SELECT FROM Node WHERE name = 'b'), "
              + "'weight', {'direction':'OUT','customHeuristicFormula':'js14679.add'})) AS path")) {
        while (rs.hasNext())
          rs.next();
      }
    }).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("cannot name a function that writes");
    assertThat(database.countType("Item", true)).isZero();
  }

  @Test
  void analyzeReportsTheCallAsAWrite() {
    final QueryEngine.AnalyzedQuery analyzed = database.getQueryEngine("sql").analyze("SELECT `js14679.twice`(21) AS r");
    assertThat(analyzed.isIdempotent()).isFalse();
    assertThat(analyzed.getOperationTypes()).contains(OperationType.CREATE, OperationType.UPDATE, OperationType.DELETE);
  }

  public static class Twice {
    public static int twice(final int v) {
      return v * 2;
    }
  }
}
